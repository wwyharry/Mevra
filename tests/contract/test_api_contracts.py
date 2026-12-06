"""API 契约测试（文档 5.6 通用命令结果与错误语义）。

全部使用假服务（dto 协议形状），不依赖 application 层未完成实现：
- Problem Details 格式（含 error_code / correlation_id）；
- 各 error_code → http_status/title 映射（domain.errors.ERROR_CODES 表）；
- 404 不泄露其他 Scope 存在性；
- 503 CAPABILITY_UNAVAILABLE 降级路径（服务缺失）；
- CommandOutcome / AsyncCommandOutcome golden case（对 dto 契约）。
"""

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from agent_memory.api.container import ServiceContainer
from agent_memory.api.errors import INTERNAL_ERROR_CODE, NOT_FOUND_DETAIL, PROBLEM_MEDIA_TYPE
from agent_memory.api.main import create_app
from agent_memory.application.dto import (
    AsyncCommandOutcome,
    CommandOutcome,
    ProblemDetail,
)
from agent_memory.config import AppConfig
from agent_memory.domain.errors import ERROR_CODES, DomainError, ResourceNotFoundError

# --------------------------------------------------------------------------- #
# Golden cases（文档 5.6 示例块的字面值）
# --------------------------------------------------------------------------- #

GOLDEN_COMMAND_OUTCOME: dict[str, Any] = {
    "command_id": "uuid",
    "resource_ids": {"claim_id": "uuid"},
    "event_seq": 12345,
    "idempotency_key": "client-generated-key",
    "status": "committed",
    "projection_wait_token": "opaque-token",
}

GOLDEN_ASYNC_OUTCOME: dict[str, Any] = {
    "job_id": "uuid",
    "status": "queued",
    "query_location": "/admin/jobs/uuid",
}

#: 一个合法的 CreateScopeRequest 请求体（dto 契约）
SCOPE_REQUEST_BODY: dict[str, Any] = {
    "scope_id": "00000000-0000-7000-8000-000000000001",
    "actor_id": "00000000-0000-7000-8000-000000000002",
    "idempotency_key": "client-generated-key",
    "name": "demo-scope",
}

RECALL_REQUEST_BODY: dict[str, Any] = {
    "scope_id": "00000000-0000-7000-8000-000000000001",
    "query": "中文检索样例",
}


class FakeMemoryCommandService:
    """MemoryCommandServiceProto 假实现：返回固定 golden 结果或抛指定错误。"""

    def __init__(
        self,
        outcome: CommandOutcome | None = None,
        error: Exception | None = None,
    ) -> None:
        self.outcome = outcome or CommandOutcome(**GOLDEN_COMMAND_OUTCOME)
        self.error = error
        self.calls: list[str] = []

    def _dispatch(self, name: str) -> CommandOutcome:
        self.calls.append(name)
        if self.error is not None:
            raise self.error
        return self.outcome

    def create_scope(self, req: Any) -> CommandOutcome:
        return self._dispatch("create_scope")

    def register_actor(self, req: Any) -> CommandOutcome:
        return self._dispatch("register_actor")

    def register_source(self, req: Any) -> CommandOutcome:
        return self._dispatch("register_source")

    def capture_artifact(self, req: Any) -> CommandOutcome:
        return self._dispatch("capture_artifact")

    def create_episode(self, req: Any) -> CommandOutcome:
        return self._dispatch("create_episode")

    def record_observation(self, req: Any) -> CommandOutcome:
        return self._dispatch("record_observation")

    def create_claim(self, req: Any) -> CommandOutcome:
        return self._dispatch("create_claim")

    def append_claim_version(self, req: Any) -> CommandOutcome:
        return self._dispatch("append_claim_version")

    def add_evidence_link(self, req: Any) -> CommandOutcome:
        return self._dispatch("add_evidence_link")

    def recompute_belief(self, req: Any) -> CommandOutcome:
        return self._dispatch("recompute_belief")

    def quarantine_source(self, req: Any) -> CommandOutcome:
        return self._dispatch("quarantine_source")

    def pin_target(self, req: Any) -> CommandOutcome:
        return self._dispatch("pin_target")


class FakeMemoryQueryService:
    """MemoryQueryServiceProto 假实现：404 语义可切换（存在性泄露测试用）。"""

    def __init__(self, error: Exception | None = None) -> None:
        self.error = error

    def _maybe(self) -> None:
        if self.error is not None:
            raise self.error

    def resolve_knowledge_seq(self, **kwargs: Any) -> int:
        self._maybe()
        return 1

    def get_claim(self, claim_id: str) -> dict[str, Any]:
        self._maybe()
        return {"claim_id": claim_id}

    def list_claims(self, scope_id: str, **kwargs: Any) -> list[dict[str, Any]]:
        self._maybe()
        return []

    def get_segment_text(self, segment_id: str) -> dict[str, Any]:
        self._maybe()
        return {"segment_id": segment_id}

    def get_current_belief(self, claim_id: str) -> dict[str, Any]:
        self._maybe()
        return {"claim_id": claim_id}


class FakeDeletionService:
    """DeletionCommandServiceProto 假实现（202 异步命令）。"""

    def __init__(self, outcome: AsyncCommandOutcome | None = None) -> None:
        self.outcome = outcome or AsyncCommandOutcome(**GOLDEN_ASYNC_OUTCOME)

    def request_deletion(self, req: Any) -> AsyncCommandOutcome:
        return self.outcome

    def get_deletion_report(self, deletion_request_id: str) -> dict[str, Any]:
        return {"deletion_request_id": deletion_request_id}


def build_client(
    tmp_path: Any,
    services: dict[str, Any] | None = None,
    *,
    config: AppConfig | None = None,
) -> TestClient:
    """构建带假服务的 TestClient（不触碰数据库）。"""
    cfg = config or AppConfig(data_root=tmp_path)
    container = ServiceContainer(cfg, service_overrides=dict(services or {}))
    app = create_app(container, config=cfg)
    return TestClient(app)


# --------------------------------------------------------------------------- #
# Problem Details 格式与错误码映射
# --------------------------------------------------------------------------- #


def test_problem_details_shape_and_correlation(tmp_path: Any) -> None:
    """Problem Details 至少含 7 字段（文档 5.6），correlation_id 随请求注入（18.1）。"""
    client = build_client(
        tmp_path,
        {"memory_command": FakeMemoryCommandService(error=DomainError("字段非法"))},
    )
    resp = client.post(
        "/capture/scopes", json=SCOPE_REQUEST_BODY, headers={"X-Correlation-ID": "cid-123"}
    )
    assert resp.status_code == 422  # DomainError 默认 INVARIANT_VIOLATION（文档 5.6）
    assert resp.headers["content-type"].startswith(PROBLEM_MEDIA_TYPE)
    body = resp.json()
    problem = ProblemDetail.model_validate(body)
    assert problem.error_code == "INVARIANT_VIOLATION"
    assert problem.status == 422
    assert problem.correlation_id == "cid-123"
    assert problem.type == "about:blank"
    assert problem.instance == "/capture/scopes"
    for key in ("type", "title", "status", "detail", "instance", "error_code", "correlation_id"):
        assert key in body


@pytest.mark.parametrize("error_code", sorted(ERROR_CODES))
def test_error_code_to_status_mapping(tmp_path: Any, error_code: str) -> None:
    """各 error_code 映射 http_status/title 与 domain.errors.ERROR_CODES 表一致（5.6）。"""
    info = ERROR_CODES[error_code]
    client = build_client(
        tmp_path,
        {
            "memory_command": FakeMemoryCommandService(
                error=DomainError("触发映射测试", error_code=error_code)
            )
        },
    )
    resp = client.post("/capture/scopes", json=SCOPE_REQUEST_BODY)
    assert resp.status_code == info.http_status
    body = resp.json()
    assert body["error_code"] == error_code
    assert body["title"] == info.title
    assert body["status"] == info.http_status


def test_domain_error_context_passthrough(tmp_path: Any) -> None:
    """非 404 错误保留结构化 context（排障用）。"""
    err = DomainError("幂等冲突", error_code="IDEMPOTENCY_CONFLICT", context={"key": "k-1"})
    client = build_client(tmp_path, {"memory_command": FakeMemoryCommandService(error=err)})
    resp = client.post("/capture/scopes", json=SCOPE_REQUEST_BODY)
    assert resp.status_code == 409
    assert resp.json()["context"] == {"key": "k-1"}


def test_unknown_error_code_requires_explicit_mapping() -> None:
    """表外错误码必须显式 status/title（契约保护）。"""
    from agent_memory.api.errors import build_problem

    with pytest.raises(ValueError):
        build_problem(error_code="NOT_A_CONTRACT_CODE", detail="x")
    problem = build_problem(
        error_code=INTERNAL_ERROR_CODE,
        detail="服务内部错误",
        status=500,
        title="Internal Server Error",
    )
    assert problem.status == 500


# --------------------------------------------------------------------------- #
# 404 不泄露存在性
# --------------------------------------------------------------------------- #


def test_404_does_not_leak_existence(tmp_path: Any) -> None:
    """404 对「不存在」「在其他 Scope 存在」响应完全一致（文档 5.6 RESOURCE_NOT_FOUND）。"""
    cfg = AppConfig(data_root=tmp_path)
    missing = ResourceNotFoundError("claim 在 scope-B 存在", context={"scope": "scope-B"})
    absent = ResourceNotFoundError("claim 从未存在")

    service = FakeMemoryQueryService(error=missing)
    client = build_client(tmp_path, {"memory_query": service}, config=cfg)
    headers = {"X-Correlation-ID": "cid-same"}
    resp_other_scope = client.get("/memory/claims/claim-1", headers=headers)

    service.error = absent
    resp_never = client.get("/memory/claims/claim-1", headers=headers)

    assert resp_other_scope.status_code == 404
    assert resp_never.status_code == 404
    body_a = resp_other_scope.json()
    body_b = resp_never.json()
    assert body_a == body_b  # 除请求自身信息外逐字一致，不泄露存在性
    assert body_a["error_code"] == "RESOURCE_NOT_FOUND"
    assert body_a["detail"] == NOT_FOUND_DETAIL
    assert body_a["context"] == {}  # 上下文裁剪：不得携带其他 Scope 线索


def test_404_unknown_route_uses_resource_not_found(tmp_path: Any) -> None:
    client = build_client(tmp_path)
    resp = client.get("/no-such-route")
    assert resp.status_code == 404
    assert resp.json()["error_code"] == "RESOURCE_NOT_FOUND"
    assert resp.json()["detail"] == NOT_FOUND_DETAIL


# --------------------------------------------------------------------------- #
# 503 CAPABILITY_UNAVAILABLE 降级
# --------------------------------------------------------------------------- #


def test_capability_unavailable_when_service_missing(tmp_path: Any) -> None:
    """检索服务缺失 → 503 CAPABILITY_UNAVAILABLE（文档 5.6），能力矩阵同步标注。

    服务已全量接线后，缺失场景用显式 None 覆盖模拟（容器 overrides 语义）。
    """
    client = build_client(
        tmp_path, {"memory_command": FakeMemoryCommandService(), "retrieval": None}
    )
    resp = client.post("/recall", json=RECALL_REQUEST_BODY)
    assert resp.status_code == 503
    body = resp.json()
    assert body["error_code"] == "CAPABILITY_UNAVAILABLE"
    assert body["title"] == ERROR_CODES["CAPABILITY_UNAVAILABLE"].title

    matrix = client.get("/admin/capability-matrix").json()
    entries = {item["name"]: item for item in matrix["capabilities"]}
    retrieval_cap = entries["API Service: Retrieval (POST /recall)"]
    assert retrieval_cap["status"] == "unavailable"
    assert retrieval_cap["degradation_path"]


def test_capability_marked_available_when_service_present(tmp_path: Any) -> None:
    """服务加载 → 能力矩阵标 unverified（0.4：无三条件证据不得标 verified）。"""
    client = build_client(tmp_path, {"memory_command": FakeMemoryCommandService()})
    matrix = client.get("/admin/capability-matrix").json()
    entries = {item["name"]: item for item in matrix["capabilities"]}
    cap = entries["API Service: Capture & Memory Commands"]
    assert cap["status"] == "unverified"


def test_capability_unavailable_on_judgment_evolution_deletion(tmp_path: Any) -> None:
    """judgment/evolution/deletion 服务缺失时协议路由同样 503 降级。"""
    client = build_client(
        tmp_path, {"judgment": None, "evolution": None, "deletion": None}
    )
    resp_j = client.post("/judgments", json={
        "scope_id": "s", "actor_id": "a", "idempotency_key": "k",
        "judgment_type": "outcome_call", "statement_json": {}, "knowledge_seq": 1,
        "context_package_id": "cp",
    })
    resp_e = client.post("/evolution/proposals", json={
        "scope_id": "s", "actor_id": "a", "idempotency_key": "k", "trigger_json": {},
        "operations": [],
    })
    resp_d = client.post("/deletion/requests", json={
        "scope_id": "s", "actor_id": "a", "idempotency_key": "k",
        "selector": {"target_type": "artifact", "target_id": "art-1"},
    })
    for resp in (resp_j, resp_e, resp_d):
        assert resp.status_code == 503
        assert resp.json()["error_code"] == "CAPABILITY_UNAVAILABLE"


# --------------------------------------------------------------------------- #
# CommandOutcome / AsyncCommandOutcome 契约形状（golden case）
# --------------------------------------------------------------------------- #


def test_command_outcome_golden(tmp_path: Any) -> None:
    """同步命令返回 CommandOutcome，逐字段等于 dto golden case（文档 5.6）。"""
    client = build_client(tmp_path, {"memory_command": FakeMemoryCommandService()})
    resp = client.post("/capture/scopes", json=SCOPE_REQUEST_BODY)
    assert resp.status_code == 200
    assert resp.json() == GOLDEN_COMMAND_OUTCOME
    # 与 dto 契约逐字段一致
    assert CommandOutcome.model_validate(resp.json()).model_dump(mode="json") == (
        GOLDEN_COMMAND_OUTCOME
    )


def test_async_command_outcome_golden(tmp_path: Any) -> None:
    """异步命令返回 202 + AsyncCommandOutcome（文档 5.6）。"""
    client = build_client(tmp_path, {"deletion": FakeDeletionService()})
    resp = client.post(
        "/deletion/requests",
        json={
            "scope_id": "s",
            "actor_id": "a",
            "idempotency_key": "k",
            "selector": {"target_type": "artifact", "target_id": "art-1"},
        },
    )
    assert resp.status_code == 202
    assert resp.json() == GOLDEN_ASYNC_OUTCOME
    assert AsyncCommandOutcome.model_validate(resp.json()).model_dump(mode="json") == (
        GOLDEN_ASYNC_OUTCOME
    )


def test_memory_command_endpoints_return_outcome(tmp_path: Any) -> None:
    """claim/evidence/belief/pin/quarantine 命令统一 CommandOutcome。"""
    service = FakeMemoryCommandService()
    client = build_client(tmp_path, {"memory_command": service})
    base = {"scope_id": "s", "actor_id": "a", "idempotency_key": "k"}
    calls = [
        ("/memory/claims", {**base, "subject_key": "subject", "content_text": "声明"}),
        ("/memory/claim-versions", {**base, "claim_id": "c1", "content_text": "修订"}),
        (
            "/memory/evidence-links",
            {
                **base,
                "claim_version_id": "cv1",
                "segment_id": "seg1",
                "polarity": "supports",
                "directness": "direct",
            },
        ),
        ("/memory/beliefs/recompute", {**base, "claim_id": "c1"}),
        ("/memory/sources/quarantine", {**base, "source_id": "src1", "reason": "污染"}),
        ("/memory/pins", {**base, "target_type": "claim", "target_id": "c1"}),
    ]
    for path, body in calls:
        resp = client.post(path, json=body)
        assert resp.status_code == 200, path
        assert resp.json() == GOLDEN_COMMAND_OUTCOME, path


# --------------------------------------------------------------------------- #
# 中间件：请求 ID/关联 ID 与请求大小限制（文档 18.1、17.2）
# --------------------------------------------------------------------------- #


def test_correlation_id_header_echoed_and_generated(tmp_path: Any) -> None:
    client = build_client(tmp_path, {"memory_command": FakeMemoryCommandService()})
    resp = client.post(
        "/capture/scopes", json=SCOPE_REQUEST_BODY, headers={"X-Request-ID": "req-77"}
    )
    assert resp.headers["X-Correlation-ID"] == "req-77"

    resp2 = client.post("/capture/scopes", json=SCOPE_REQUEST_BODY)
    generated = resp2.headers["X-Correlation-ID"]
    assert generated and generated != "req-77"


def test_request_size_limit(tmp_path: Any) -> None:
    """请求体超过 max_request_bytes → 400 VALIDATION_FAILED（文档 17.2）。"""
    config = AppConfig(data_root=tmp_path)
    config.api.max_request_bytes = 512
    client = build_client(tmp_path, {"memory_command": FakeMemoryCommandService()}, config=config)
    oversized = dict(SCOPE_REQUEST_BODY)
    oversized["policy_json"] = {"blob": "x" * 2048}
    resp = client.post("/capture/scopes", json=oversized)
    assert resp.status_code == 400
    body = resp.json()
    assert body["error_code"] == "VALIDATION_FAILED"
    assert "max_request_bytes" in body["context"]


def test_request_validation_error_maps_to_400_problem(tmp_path: Any) -> None:
    """结构/字段校验失败 → 400 VALIDATION_FAILED problem+json（文档 5.6），而非 422。"""
    client = build_client(tmp_path, {"memory_command": FakeMemoryCommandService()})
    resp = client.post("/capture/scopes", json={"name": "缺公共字段"})
    assert resp.status_code == 400
    body = resp.json()
    assert body["error_code"] == "VALIDATION_FAILED"
    assert body["context"]["errors"]


# --------------------------------------------------------------------------- #
# 健康检查（文档 18.4）
# --------------------------------------------------------------------------- #


def test_health_live_report(tmp_path: Any) -> None:
    client = build_client(tmp_path)
    body = client.get("/health/live").json()
    assert body["check"] == "live"
    assert body["status"] in ("ok", "degraded")
