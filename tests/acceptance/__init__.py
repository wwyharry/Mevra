"""验收套件（文档 19.2 INV-001—INV-023）共享装配。

验收测试以端到端场景独立验证每条协议不变量；本包只放跨文件共享的
装配件（SQL 直插片段/来源组、Job 上下文、计数器），场景本身留在
`test_invariants_a.py` / `test_invariants_b.py`，断言直接对应 19.2 通过标准。

引导惯例同 `tests/integration/__init__.py`：夹具数据允许 SQL 直插（19.1），
业务语义一律走规范命令或既有服务 API。
"""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import text

from agent_memory.domain.ports import LeaseHandle
from agent_memory.workers.registry import JobContext, JobType

#: 64 位零哈希占位（与既有夹具一致）
HASH64 = "0" * 64


def count_sql(env: Any, sql: str, **params: Any) -> int:
    """单值计数查询（断言残留/重复数为 0 用）。"""
    with env.session_factory() as session:
        return int(session.execute(text(sql), params).scalar_one())


def insert_segment(
    env: Any,
    *,
    artifact_id: str,
    scope_id: str,
    content: str,
    ordinal: int = 1,
    event_seq: int = 1,
) -> str:
    """SQL 直插证据片段（绕过解析 Job；19.1 夹具惯例）。"""
    from agent_memory.domain.value_objects import content_hash, normalize_text

    segment_id = str(uuid.uuid4())
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO core.artifact_segments"
                " (segment_id, artifact_id, scope_id, segment_ordinal, locator_json,"
                "  content_text, content_sha256, normalization_version, event_seq, recorded_at)"
                " VALUES (:sid, :aid, :scid, :ord, '{}'::jsonb, :content, :hash,"
                "  'segment-norm-v1', :eseq, now())"
            ),
            {
                "sid": segment_id,
                "aid": artifact_id,
                "scid": scope_id,
                "ord": ordinal,
                "content": content,
                "hash": content_hash(normalize_text(content)),
                "eseq": event_seq,
            },
        )
        session.commit()
    return segment_id


def insert_source_group(env: Any, scope_id: str, *, method: str = "retelling_origin") -> str:
    """SQL 直插来源组（INV-002：多代转述归并同一来源组，文档 6.5）。

    `core.source_groups` 无规范命令入口（来源组归并属评审流程），夹具直插
    并把组置信标注为 pending_review，语义与 `add_evidence_link` 的
    source_group_pending_review 一致。
    """
    group_id = str(uuid.uuid4())
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO core.source_groups"
                " (source_group_id, scope_id, group_method, method_version,"
                "  confidence_label, created_event_seq, recorded_at)"
                " VALUES (:gid, :sid, :method, 'sg-v1', 'pending_review', 1, now())"
            ),
            {"gid": group_id, "sid": scope_id, "method": method},
        )
        session.commit()
    return group_id


def insert_source_group_member(
    env: Any, *, source_group_id: str, source_id: str, role: str = "origin"
) -> None:
    """SQL 直插来源组成员（文档 6.5：成员关系变化以新断言表达）。"""
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO core.source_group_members"
                " (source_group_id, source_id, membership_role, evidence_json,"
                "  event_seq, recorded_at)"
                " VALUES (:gid, :sid, :role, '{}'::jsonb, 1, now())"
            ),
            {"gid": source_group_id, "sid": source_id, "role": role},
        )
        session.commit()


def make_job_ctx(
    env: Any,
    *,
    job_type: JobType,
    payload: dict[str, Any],
    scope_id: str,
    actor_id: str | None = None,
    gateway: Any = None,
    services: dict[str, Any] | None = None,
    fence_token: int = 1,
    job_id: str | None = None,
) -> JobContext:
    """构造 JobContext（无 runner 时直调 handler；workers/registry 契约）。"""

    class _Q:
        def heartbeat(self, handle: Any, *, extend_seconds: Any) -> bool:
            return True

    handle = LeaseHandle(
        job_id=job_id or str(uuid.uuid4()),
        attempt_id=str(uuid.uuid4()),
        fence_token=fence_token,
        worker_id="w1",
    )
    merged: dict[str, Any] = {"app_env": env}
    merged.update(services or {})
    return JobContext(
        handle=handle,
        job_id=handle.job_id,
        job_type=job_type,
        job_version=1,
        payload=dict(payload),
        scope_id=scope_id,
        correlation_id=None,
        attempt_no=1,
        queue=_Q(),
        model_gateway=gateway,
        services=merged,
    )


def make_job_ctx_with_actor(
    env: Any,
    *,
    job_type: JobType,
    payload: dict[str, Any],
    scope_id: str,
    actor_id: str,
    gateway: Any = None,
    services: dict[str, Any] | None = None,
) -> JobContext:
    """带 actor 的 JobContext 便捷构造（payload 注入 actor_id）。"""
    body = dict(payload)
    body.setdefault("actor_id", actor_id)
    return make_job_ctx(
        env,
        job_type=job_type,
        payload=body,
        scope_id=scope_id,
        actor_id=actor_id,
        gateway=gateway,
        services=services,
    )


__all__ = [
    "HASH64",
    "count_sql",
    "insert_segment",
    "insert_source_group",
    "insert_source_group_member",
    "make_job_ctx",
    "make_job_ctx_with_actor",
]
