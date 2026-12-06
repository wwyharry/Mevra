"""周期扫描器扫描分支集成测试（文档 12.6、12.1、7.6、11.2、14.5）。

覆盖已确认缺陷 C2：Scheduler 把 `{"scanner": ...}` 入队到业务 JobType，但原
handler 缺少业务主键而永久失败。回归断言各 handler 在 scanner 载荷下真正扫描
并生成携带正确主键的子任务：

- 到期 VerificationPlan → VERIFICATION_DUE（payload.plan_id + adapter_key）；
- 到期影子 → SHADOW_DESTROY（payload.shadow_id）；
- 未完成删除请求 → DELETE_CONTENT（payload.deletion_request_id），
  且 dead（max_attempts 耗尽）任务仍可被扫描续跑；
- 删除残留扫描 → 对未完成请求报告在线残留；
- BACKUP / RESTORE_VERIFY handler 已注册（无参时如实 skipped，不恒失败）。
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from agent_memory.deletion.handlers import handle_delete_content
from agent_memory.domain.enums import JobType
from agent_memory.domain.ports import LeaseHandle
from agent_memory.evolution.handlers import EvolutionServices, shadow_destroy_handler
from agent_memory.infrastructure.adapters.clock import SystemClock
from agent_memory.infrastructure.adapters.idgen import IdGenerator
from agent_memory.infrastructure.db.job_queue import PostgresJobQueue
from agent_memory.infrastructure.db.session import build_session_factory
from agent_memory.judgment.handlers import handle_verification_due
from agent_memory.workers.registry import HandlerRegistry, JobContext
from integration import app_env, truncate_all

pytestmark = pytest.mark.integration


def _json(payload: dict) -> str:
    return json.dumps(payload, ensure_ascii=False)


def _queue(db_engine) -> PostgresJobQueue:
    clock = SystemClock()
    return PostgresJobQueue(db_engine, clock=clock, idgen=IdGenerator(clock))


def _ctx(payload: dict, services: dict, queue, *, job_type: JobType) -> JobContext:
    handle = LeaseHandle(
        job_id=str(uuid.uuid4()),
        attempt_id=str(uuid.uuid4()),
        fence_token=1,
        worker_id="test-worker",
    )
    return JobContext(
        handle=handle,
        job_id=handle.job_id,
        job_type=job_type,
        job_version=1,
        payload=payload,
        scope_id=None,
        correlation_id=None,
        attempt_no=1,
        queue=queue,
        services=services,
    )


def _seed_scope_actor(conn) -> tuple[uuid.UUID, uuid.UUID]:
    scope_id, actor_id = uuid.uuid4(), uuid.uuid4()
    conn.execute(
        text(
            "INSERT INTO core.scopes "
            "(scope_id, scope_type, name, policy_json, created_event_seq, recorded_at) "
            "VALUES (:sid, 'user', 'scanner-test', '{}'::jsonb, 1, now())"
        ),
        {"sid": scope_id},
    )
    conn.execute(
        text(
            "INSERT INTO core.actors "
            "(actor_id, scope_id, actor_type, display_name, external_key, "
            " created_event_seq, recorded_at) "
            "VALUES (:aid, :sid, 'agent', 'tester', 'scanner-actor', 1, now())"
        ),
        {"aid": actor_id, "sid": scope_id},
    )
    return scope_id, actor_id


def _seed_due_plan(conn, *, scope_id, actor_id) -> uuid.UUID:
    judgment_id, plan_id = uuid.uuid4(), uuid.uuid4()
    conn.execute(
        text(
            "INSERT INTO core.judgment_snapshots "
            "(judgment_id, scope_id, episode_id, judgment_type, statement_json, knowledge_seq, "
            " world_as_of, context_package_id, audit_complete, actor_id, judged_at, event_seq, "
            " recorded_at) "
            "VALUES (:jid, :sid, NULL, 'verification', '{}'::jsonb, 1, NULL, NULL, true, "
            " :aid, now(), 1, now())"
        ),
        {"jid": judgment_id, "sid": scope_id, "aid": actor_id},
    )
    conn.execute(
        text(
            "INSERT INTO core.verification_plans "
            "(plan_id, judgment_id, scope_id, metric_json, window_range, source_policy_json, "
            " counterevidence_policy_json, adapter_key, plan_status, dedupe_key, "
            " is_retrospective, event_seq, recorded_at) "
            "VALUES (:pid, :jid, :sid, :metric, tstzrange(now() - interval '2 hours', NULL, '[)'), "
            " '{}'::jsonb, '{}'::jsonb, 'local_test', 'scheduled', :dedupe, false, 1, now())"
        ),
        {
            "pid": plan_id,
            "jid": judgment_id,
            "sid": scope_id,
            "metric": _json({"metric": "m", "computation": "c", "method": "local_test"}),
            "dedupe": f"plan:{plan_id}",
        },
    )
    return plan_id


def _seed_expired_shadow(conn, *, scope_id, actor_id) -> uuid.UUID:
    proposal_id, shadow_id = uuid.uuid4(), uuid.uuid4()
    now = datetime.now(UTC)
    conn.execute(
        text(
            "INSERT INTO evolution.proposals "
            "(proposal_id, scope_id, trigger_json, baseline_seq, baseline_manifest_id, "
            " target_summary_json, risk_level, status, rejection_criteria_json, candidate_hash, "
            " dedupe_key, created_by_actor_id, created_event_seq, recorded_at, current_run_id) "
            "VALUES (:pid, :sid, '{}'::jsonb, 1, NULL, '{}'::jsonb, 'R1', 'proposed', "
            " '{}'::jsonb, :hash, :dedupe, :aid, 1, now(), NULL)"
        ),
        {
            "pid": proposal_id,
            "sid": scope_id,
            "hash": "0" * 64,
            "dedupe": f"proposal:{proposal_id}",
            "aid": actor_id,
        },
    )
    conn.execute(
        text(
            "INSERT INTO evolution.shadow_snapshots "
            "(shadow_id, proposal_id, manifest_json, shadow_mode, database_key, "
            " storage_usage_bytes, build_status, created_at, expires_at, destroyed_at, "
            " event_seq, recorded_at) "
            "VALUES (:shid, :pid, '{}'::jsonb, 's2_database', :dbkey, 0, 'built', :created, "
            " :expires, NULL, 1, now())"
        ),
        {
            "shid": shadow_id,
            "pid": proposal_id,
            "dbkey": f"shadow:{str(shadow_id)[:8]}",
            "created": now - timedelta(hours=2),
            "expires": now - timedelta(hours=1),
        },
    )
    return shadow_id


def _seed_unfinished_deletion(conn, *, scope_id, actor_id) -> uuid.UUID:
    request_id = uuid.uuid4()
    manifest = {
        "scope_id": str(scope_id),
        "deletion_type": "artifact",
        "resolved_watermark": 1,
        "resolved_at": datetime.now(UTC).isoformat(),
        "purge": {},
        "affected": {},
    }
    conn.execute(
        text(
            "INSERT INTO ops.deletion_requests "
            "(deletion_request_id, scope_id, requested_by_actor_id, authorization_json, "
            " selector_json, deletion_policy, status, backup_policy_json, created_at, "
            " approved_at, completed_at, report_json) "
            "VALUES (:rid, :sid, :aid, '{}'::jsonb, :selector, 'purge', 'failed', "
            " '{}'::jsonb, now(), now(), NULL, NULL)"
        ),
        {
            "rid": request_id,
            "sid": scope_id,
            "aid": actor_id,
            "selector": _json({"resolved": manifest}),
        },
    )
    return request_id


def _insert_dead_delete_job(conn, *, request_id, scope_id) -> uuid.UUID:
    job_id = uuid.uuid4()
    conn.execute(
        text(
            "INSERT INTO ops.jobs "
            "(job_id, scope_id, job_type, job_version, payload_json, status, priority, "
            " dedupe_key, available_at, fence_token, max_attempts, attempt_count, "
            " created_event_seq, created_at, updated_at) "
            "VALUES (:jid, :sid, 'delete_content', 1, :payload, 'dead', 100, :dedupe, now(), "
            " 3, 1, 1, 1, now(), now())"
        ),
        {
            "jid": job_id,
            "sid": scope_id,
            "payload": _json({"deletion_request_id": str(request_id)}),
            "dedupe": f"delete_content:{request_id}",
        },
    )
    return job_id


def _job_payloads(db_engine, job_type: str, dedupe_prefix: str) -> list[dict]:
    with db_engine.begin() as conn:
        rows = conn.execute(
            text(
                "SELECT payload_json FROM ops.jobs WHERE job_type = :jt "
                "AND dedupe_key LIKE :prefix"
            ),
            {"jt": job_type, "prefix": f"{dedupe_prefix}%"},
        ).all()
    return [dict(row[0]) for row in rows]


def test_verification_due_scanner_enqueues_plans(db_engine, tmp_path, test_dsn):
    """到期计划扫描：生成带 plan_id + adapter_key 的 VERIFICATION_DUE（12.6、11.2）。"""
    truncate_all(db_engine)
    with db_engine.begin() as conn:
        scope_id, actor_id = _seed_scope_actor(conn)
        plan_id = _seed_due_plan(conn, scope_id=scope_id, actor_id=actor_id)
    queue = _queue(db_engine)
    with app_env(test_dsn, tmp_path) as env:
        result = handle_verification_due(
            _ctx(
                {"scanner": "verification_due"},
                {"app_env": env},
                queue,
                job_type=JobType.VERIFICATION_DUE,
            )
        )
    assert result["scanner"] == "verification_due"
    payloads = _job_payloads(db_engine, "verification_due", "verification_due:")
    matching = [p for p in payloads if p.get("plan_id") == str(plan_id)]
    assert len(matching) == 1
    assert matching[0]["adapter_key"] == "local_test"


def test_shadow_scanner_enqueues_expired_shadows(db_engine):
    """到期影子扫描：生成带 shadow_id 的 SHADOW_DESTROY（12.6、14.5）。"""
    truncate_all(db_engine)
    with db_engine.begin() as conn:
        scope_id, actor_id = _seed_scope_actor(conn)
        shadow_id = _seed_expired_shadow(conn, scope_id=scope_id, actor_id=actor_id)
    queue = _queue(db_engine)
    services = EvolutionServices(
        session_factory=build_session_factory(db_engine),
        env=None,
        shadow_manager=None,
    )
    result = shadow_destroy_handler(
        _ctx(
            {"scanner": "shadow_staging_expiry"},
            {"evolution_services": services},
            queue,
            job_type=JobType.SHADOW_DESTROY,
        )
    )
    assert result["expired"] == 1
    payloads = _job_payloads(db_engine, "shadow_destroy", "shadow:")
    assert [p["shadow_id"] for p in payloads] == [str(shadow_id)]


def test_deletion_resume_scanner_enqueues_request_ids(db_engine, tmp_path, test_dsn):
    """未完成删除请求扫描：生成带 deletion_request_id 的 DELETE_CONTENT（12.6、7.6）。"""
    truncate_all(db_engine)
    with db_engine.begin() as conn:
        scope_id, actor_id = _seed_scope_actor(conn)
        request_id = _seed_unfinished_deletion(conn, scope_id=scope_id, actor_id=actor_id)
    queue = _queue(db_engine)
    with app_env(test_dsn, tmp_path) as env:
        result = handle_delete_content(
            _ctx(
                {"scanner": "deletion_resume"},
                {"app_env": env},
                queue,
                job_type=JobType.DELETE_CONTENT,
            )
        )
    assert result["unfinished"] == 1
    payloads = _job_payloads(db_engine, "delete_content", "delete_content:")
    assert [p["deletion_request_id"] for p in payloads] == [str(request_id)]


def test_deletion_resume_retries_dead_request(db_engine, tmp_path, test_dsn):
    """max_attempts 耗尽的 dead 请求仍被扫描续跑（7.6：按 DeletionItem 幂等续跑）。"""
    truncate_all(db_engine)
    with db_engine.begin() as conn:
        scope_id, actor_id = _seed_scope_actor(conn)
        request_id = _seed_unfinished_deletion(conn, scope_id=scope_id, actor_id=actor_id)
        _insert_dead_delete_job(conn, request_id=request_id, scope_id=scope_id)
    queue = _queue(db_engine)
    with app_env(test_dsn, tmp_path) as env:
        handle_delete_content(
            _ctx(
                {"scanner": "deletion_resume"},
                {"app_env": env},
                queue,
                job_type=JobType.DELETE_CONTENT,
            )
        )
    with db_engine.begin() as conn:
        rows = conn.execute(
            text(
                "SELECT status, attempt_count FROM ops.jobs WHERE job_type = 'delete_content' "
                "AND dedupe_key = :dedupe ORDER BY created_at"
            ),
            {"dedupe": f"delete_content:{request_id}"},
        ).all()
    assert len(rows) == 2  # dead 历史保留 + 新入队的续跑任务
    active = [row for row in rows if row[0] in ("queued", "leased", "running", "retry_wait")]
    assert len(active) == 1
    assert int(active[0][1]) == 0


def test_verify_residues_scanner_reports_unfinished(db_engine, tmp_path, test_dsn):
    """残留扫描：对未完成请求执行在线核对并报告（12.6、12.5）。"""
    truncate_all(db_engine)
    with db_engine.begin() as conn:
        scope_id, actor_id = _seed_scope_actor(conn)
        request_id = _seed_unfinished_deletion(conn, scope_id=scope_id, actor_id=actor_id)
    queue = _queue(db_engine)
    with app_env(test_dsn, tmp_path) as env:
        result = handle_delete_content(
            _ctx(
                {"scanner": "verify_residues"},
                {"app_env": env, "artifact_store": env.artifact_store},
                queue,
                job_type=JobType.DELETE_CONTENT,
            )
        )
    assert result["scanner"] == "verify_residues"
    assert str(request_id) in result["results"]
    assert result["results"][str(request_id)]["ok"] is True


def test_backup_handlers_registered():
    """BACKUP / RESTORE_VERIFY 有处理器（12.6：不再无 handler 恒失败）。"""
    from agent_memory.infrastructure.backup.handlers import register_handlers

    registry = HandlerRegistry()
    register_handlers(registry)
    registered = set(registry.registered_types())
    assert {JobType.BACKUP, JobType.RESTORE_VERIFY} <= registered
