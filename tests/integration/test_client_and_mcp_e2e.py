"""AgentMemoryClient + StdioMCPServer 真实 PostgreSQL + FastAPI 端到端集成测试。

覆盖新库首次引导（`_ensure_bootstrap_identity`）→ HTTP API → `ServiceContainer` →
`SqlLedgerWriter` → 真实 PostgreSQL 的完整链路：
`remember` → `audit` → `correct` → `pin` → `forget` → MCP JSON-RPC stdio 交互。
"""

from __future__ import annotations

import io
import json
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient

from agent_memory.api.container import ServiceContainer
from agent_memory.api.main import create_app
from agent_memory.cli.commands_db import _ensure_bootstrap_identity
from agent_memory.client import AgentMemoryClient
from agent_memory.config import AppConfig
from agent_memory.mcp import StdioMCPServer

pytestmark = pytest.mark.integration


def _libpq_dsn(sa_dsn: str) -> str:
    return sa_dsn.replace("postgresql+psycopg://", "postgresql://")


def _asgi_transport(tc: TestClient) -> httpx.MockTransport:
    def _forward(req: httpx.Request) -> httpx.Response:
        resp = tc.request(
            req.method,
            str(req.url),
            content=req.content,
            headers=dict(req.headers),
        )
        return httpx.Response(
            status_code=resp.status_code,
            headers=dict(resp.headers),
            content=resp.content,
        )

    return httpx.MockTransport(_forward)


def test_facade_and_mcp_e2e_on_real_postgres(
    db_engine: Any, test_dsn: str, tmp_path: Path
) -> None:
    """新库经 _ensure_bootstrap_identity 后，Facade 与 MCP 全流程在真实 PG 跑通。"""
    with psycopg.connect(_libpq_dsn(test_dsn), autocommit=True) as raw_conn:
        _ensure_bootstrap_identity(raw_conn)
        # 幂等性：重复调用无副作用
        _ensure_bootstrap_identity(raw_conn)

    cfg = AppConfig(data_root=tmp_path)
    cfg.database.dsn = test_dsn
    cfg.models.mode = "dev"
    cfg.models.adapter = "deterministic_stub"
    cfg.models.embedding_adapter = "deterministic_stub"

    container = ServiceContainer(cfg, engine=db_engine)
    assert container.ledger_writer is not None
    assert container.ledger_writer.is_writer is True
    try:
        app = create_app(container, config=cfg)
        with TestClient(app) as tc, AgentMemoryClient.from_http(
            "http://testserver",
            workspace="e2e-demo",
            actor_name="alice",
            transport=_asgi_transport(tc),
        ) as client:
            # 1) remember：自动建 Scope/Actor/Source → Artifact + Claim
            saved = client.remember(
                "PostgreSQL 17 with pgvector is the canonical store.",
                subject="arch:database",
                trust_zone="user_confirmed",
            )
            assert saved["artifact_id"]
            assert saved["claim_id"]
            assert saved["event_seq"] > 0

            # 2) audit：读取真实库里的 Claim 与当前信念
            audit = client.audit(saved["claim_id"])
            assert audit["claim"]["claim_id"] == saved["claim_id"]

            # 3) correct：追加新版本 + 确定性重算信念
            corrected = client.correct(
                saved["claim_id"],
                "PostgreSQL 17+ with pgvector is the canonical store.",
                reason="version_clarification",
            )
            assert corrected["claim_version_id"]
            assert corrected["belief_revision_id"]

            # 4) pin：固定关键声明
            pin_res = client.pin(saved["claim_id"], reason="core invariant")
            assert pin_res.status == "committed"

            # 5) MCP stdio 端到端调用 memory_remember / memory_audit / memory_forget
            server = StdioMCPServer(client)
            mcp_reqs = [
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "memory_remember",
                        "arguments": {
                            "content": "External webpage says use SQLite.",
                            "subject": "arch:database-rumor",
                            "trust_zone": "external_untrusted",
                            "source_type": "web",
                            "source_name": "blog-post",
                        },
                    },
                },
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": "memory_audit",
                        "arguments": {"claim_id": saved["claim_id"]},
                    },
                },
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "memory_forget",
                        "arguments": {
                            "target_id": saved["artifact_id"],
                            "target_type": "artifact",
                            "reason": "e2e_cleanup",
                        },
                    },
                },
            ]
            stdin = io.StringIO("\n".join(json.dumps(r) for r in mcp_reqs) + "\n")
            stdout = io.StringIO()
            assert server.serve_forever(stdin=stdin, stdout=stdout) == 0

            resps = [json.loads(line) for line in stdout.getvalue().splitlines() if line.strip()]
            assert len(resps) == 4
            assert resps[1]["result"]["isError"] is False
            rumor = json.loads(resps[1]["result"]["content"][0]["text"])
            assert rumor["trust_zone"] == "external_untrusted"
            assert rumor["claim_id"]

            assert resps[2]["result"]["isError"] is False
            audit_mcp = json.loads(resps[2]["result"]["content"][0]["text"])
            assert audit_mcp["claim"]["claim_id"] == saved["claim_id"]

            assert resps[3]["result"]["isError"] is False
            forget_mcp = json.loads(resps[3]["result"]["content"][0]["text"])
            assert forget_mcp["status"] == "queued"
    finally:
        container.close()
