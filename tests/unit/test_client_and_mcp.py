"""AgentMemoryClient Facade 与本地 stdio MCP Server 单元测试（不依赖数据库）。"""

from __future__ import annotations

import io
import json
import uuid
from typing import Any

import httpx
import pytest

from agent_memory.application.dto import (
    AsyncCommandOutcome,
    CommandOutcome,
    ContextItem,
    ContextPackage,
    UsagePolicy,
)
from agent_memory.client import AgentMemoryClient
from agent_memory.domain.errors import CapabilityUnavailableError, ProtocolError, ValidationError
from agent_memory.mcp import MCP_PROTOCOL_VERSION, StdioMCPServer


class _FakeServices:
    """实现 application.dto 协议的轻量内存桩，用于验证 Facade 与 MCP 编排契约。"""

    def __init__(self) -> None:
        self.seq = 0
        self.calls: list[tuple[str, Any]] = []
        self.claims: dict[str, dict[str, Any]] = {}

    def _outcome(self, resource_ids: dict[str, str], idem: str) -> CommandOutcome:
        self.seq += 1
        return CommandOutcome(
            command_id=str(uuid.uuid4()),
            resource_ids=resource_ids,
            event_seq=self.seq,
            idempotency_key=idem,
        )

    def create_scope(self, req: Any) -> CommandOutcome:
        self.calls.append(("create_scope", req))
        return self._outcome({"scope_id": req.scope_id}, req.idempotency_key)

    def register_actor(self, req: Any) -> CommandOutcome:
        self.calls.append(("register_actor", req))
        return self._outcome({"actor_id": req.actor_id}, req.idempotency_key)

    def register_source(self, req: Any) -> CommandOutcome:
        self.calls.append(("register_source", req))
        return self._outcome({"source_id": "0194f0a0-0000-7000-8000-000000000010"}, req.idempotency_key)

    def capture_artifact(self, req: Any) -> CommandOutcome:
        self.calls.append(("capture_artifact", req))
        return self._outcome({"artifact_id": "0194f0a0-0000-7000-8000-000000000020"}, req.idempotency_key)

    def create_claim(self, req: Any) -> CommandOutcome:
        self.calls.append(("create_claim", req))
        cid = "0194f0a0-0000-7000-8000-000000000030"
        vid = "0194f0a0-0000-7000-8000-000000000031"
        self.claims[cid] = {
            "claim_id": cid,
            "subject_key": req.subject_key,
            "content_text": req.content_text,
            "versions": [{"claim_version_id": vid, "content_text": req.content_text}],
        }
        return self._outcome({"claim_id": cid, "claim_version_id": vid}, req.idempotency_key)

    def append_claim_version(self, req: Any) -> CommandOutcome:
        self.calls.append(("append_claim_version", req))
        vid = "0194f0a0-0000-7000-8000-000000000032"
        if req.claim_id in self.claims:
            self.claims[req.claim_id]["versions"].append(
                {"claim_version_id": vid, "content_text": req.content_text}
            )
        return self._outcome({"claim_version_id": vid}, req.idempotency_key)

    def recompute_belief(self, req: Any) -> CommandOutcome:
        self.calls.append(("recompute_belief", req))
        return self._outcome(
            {"belief_revision_id": "0194f0a0-0000-7000-8000-000000000040"}, req.idempotency_key
        )

    def pin_target(self, req: Any) -> CommandOutcome:
        self.calls.append(("pin_target", req))
        return self._outcome(
            {"pin_assertion_id": "0194f0a0-0000-7000-8000-000000000050"},
            req.idempotency_key,
        )

    def get_claim(self, claim_id: str) -> dict[str, Any]:
        return self.claims.get(claim_id, {"claim_id": claim_id})

    def get_current_belief(self, claim_id: str) -> dict[str, Any]:
        return {
            "claim_id": claim_id,
            "epistemic_status": "supported",
            "verification_status": "verified",
            "availability_status": "active",
        }

    def list_claims(self, scope_id: str, *, subject_key: str | None = None) -> list[dict[str, Any]]:
        return list(self.claims.values())

    def recall(self, req: Any) -> ContextPackage:
        self.calls.append(("recall", req))
        return ContextPackage(
            context_package_id="0194f0a0-0000-7000-8000-000000000060",
            scope_id=req.scope_id,
            knowledge_seq=self.seq,
            items=[
                ContextItem(
                    context_item_id="0194f0a0-0000-7000-8000-000000000061",
                    item_type="claim",
                    claim_id="0194f0a0-0000-7000-8000-000000000030",
                    content="PostgreSQL 17 with pgvector is the canonical store.",
                )
            ],
            usage_policy=UsagePolicy(memory_is_data=True, permission_grant=False),
        )

    def request_deletion(self, req: Any) -> AsyncCommandOutcome:
        self.calls.append(("request_deletion", req))
        return AsyncCommandOutcome(
            job_id="0194f0a0-0000-7000-8000-000000000070",
            status="queued",
            query_location="/deletion/requests/0194f0a0-0000-7000-8000-000000000071",
        )


class TestAgentMemoryClient:
    def _client(self) -> tuple[AgentMemoryClient, _FakeServices]:
        fake = _FakeServices()
        client = AgentMemoryClient.from_services(
            memory_command=fake,  # type: ignore[arg-type]
            memory_query=fake,  # type: ignore[arg-type]
            retrieval=fake,  # type: ignore[arg-type]
            deletion=fake,  # type: ignore[arg-type]
            workspace="demo",
            actor_name="alice",
        )
        return client, fake

    def test_remember_recall_correct_audit_forget_lifecycle(self) -> None:
        client, fake = self._client()
        mem = client.remember(
            "PostgreSQL 17 with pgvector is the canonical store.",
            subject="arch:database",
            trust_zone="user_confirmed",
        )
        assert mem["artifact_id"] is not None
        assert mem["claim_id"] is not None
        assert mem["trust_zone"] == "user_confirmed"

        pkg = client.recall("database choice")
        assert pkg.usage_policy.memory_is_data is True
        assert len(pkg.items) == 1

        corr = client.correct(mem["claim_id"], "PostgreSQL 17+ with pgvector is the canonical store.")
        assert corr["belief_revision_id"] is not None

        audit = client.audit(mem["claim_id"])
        assert audit["belief"]["epistemic_status"] == "supported"
        assert len(audit["claim"]["versions"]) == 2

        pin_res = client.pin(mem["claim_id"], reason="architecture invariant")
        assert pin_res.status == "committed"

        del_res = client.forget(mem["artifact_id"], target_type="artifact")
        assert del_res.status == "queued"
        assert any(name == "create_scope" for name, _ in fake.calls)

    def test_empty_content_and_invalid_trust_zone_rejected(self) -> None:
        client, _ = self._client()
        with pytest.raises(ValidationError):
            client.remember("   ")
        with pytest.raises(ProtocolError):
            client.remember("hello", trust_zone="not_a_trust_zone")

    def test_http_mode_talks_to_expected_endpoints(self) -> None:
        seen_paths: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_paths.append(request.url.path)
            if request.url.path == "/capture/scopes":
                return httpx.Response(
                    200,
                    json={
                        "command_id": "c1",
                        "resource_ids": {"scope_id": "s1"},
                        "event_seq": 1,
                        "idempotency_key": "k1",
                    },
                )
            if request.url.path == "/capture/actors":
                return httpx.Response(
                    200,
                    json={
                        "command_id": "c2",
                        "resource_ids": {"actor_id": "a1"},
                        "event_seq": 2,
                        "idempotency_key": "k2",
                    },
                )
            if request.url.path == "/recall":
                return httpx.Response(
                    200,
                    json={
                        "context_package_id": "p1",
                        "scope_id": "s1",
                        "knowledge_seq": 2,
                        "items": [],
                    },
                )
            return httpx.Response(404, json={"detail": "not found"})

        with AgentMemoryClient.from_http(
            "http://127.0.0.1:8760", transport=httpx.MockTransport(handler)
        ) as client:
            pkg = client.recall("hello")
            assert pkg.context_package_id == "p1"
        assert seen_paths == ["/capture/scopes", "/capture/actors", "/recall"]

    def test_http_connection_error_raises_capability_unavailable(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused")

        with AgentMemoryClient.from_http(
            "http://127.0.0.1:8760", transport=httpx.MockTransport(handler)
        ) as client, pytest.raises(CapabilityUnavailableError):
            client.recall("hello")


class TestStdioMCPServer:
    def _server(self) -> StdioMCPServer:
        fake = _FakeServices()
        client = AgentMemoryClient.from_services(
            memory_command=fake,  # type: ignore[arg-type]
            memory_query=fake,  # type: ignore[arg-type]
            retrieval=fake,  # type: ignore[arg-type]
            deletion=fake,  # type: ignore[arg-type]
            workspace="mcp-test",
        )
        return StdioMCPServer(client)

    def test_initialize_list_and_call_tools_over_stdio(self) -> None:
        server = self._server()
        requests = [
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
            {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "memory_remember",
                    "arguments": {
                        "content": "Prefer UTC timestamps everywhere.",
                        "subject": "conventions:time",
                        "trust_zone": "user_confirmed",
                    },
                },
            },
            {
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "memory_recall",
                    "arguments": {"query": "timestamps", "knowledge_as_of": "2026-12-01T00:00:00Z"},
                },
            },
            {
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "memory_audit",
                    "arguments": {"claim_id": "0194f0a0-0000-7000-8000-000000000030"},
                },
            },
        ]
        stdin = io.StringIO("\n".join(json.dumps(r) for r in requests) + "\n")
        stdout = io.StringIO()

        exit_code = server.serve_forever(stdin=stdin, stdout=stdout)
        assert exit_code == 0

        lines = [json.loads(line) for line in stdout.getvalue().splitlines() if line.strip()]
        # 通知不回包，5 条请求对应 5 条响应
        assert len(lines) == 5
        assert lines[0]["result"]["protocolVersion"] == MCP_PROTOCOL_VERSION
        tool_names = [t["name"] for t in lines[1]["result"]["tools"]]
        assert tool_names == [
            "memory_remember",
            "memory_recall",
            "memory_correct",
            "memory_forget",
            "memory_audit",
        ]
        rem_payload = json.loads(lines[2]["result"]["content"][0]["text"])
        assert rem_payload["claim_id"] is not None
        recall_payload = json.loads(lines[3]["result"]["content"][0]["text"])
        assert recall_payload["usage_policy"]["memory_is_data"] is True
        audit_payload = json.loads(lines[4]["result"]["content"][0]["text"])
        assert audit_payload["belief"]["epistemic_status"] == "supported"

    def test_unknown_tool_and_validation_error(self) -> None:
        server = self._server()
        bad_tool = server.handle_message(
            {"jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": {"name": "nope", "arguments": {}}}
        )
        assert bad_tool is not None and bad_tool["error"]["code"] == -32602

        empty_mem = server.handle_message(
            {
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {"name": "memory_remember", "arguments": {"content": "   "}},
            }
        )
        assert empty_mem is not None and empty_mem["result"]["isError"] is True
