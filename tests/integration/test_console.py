"""Minimal Console contract and integration tests (M4: diff view / approve / pin / reversal).

- Page & read-only views: real PostgreSQL (`db_engine`), never touching canonical write paths;
- Command endpoints: fake services verify delegation and 503 degradation;
- Diff calculation: mismatch between expected_head and current head flags `changed` (§13.7).
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from agent_memory.api.container import ServiceContainer
from agent_memory.api.main import create_app
from agent_memory.api.routes import console as console_routes
from agent_memory.application.dto import CommandOutcome
from agent_memory.config import AppConfig

pytestmark = pytest.mark.integration


def _client(tmp_path: Any, engine: Any = None, overrides: dict[str, Any] | None = None) -> TestClient:
    cfg = AppConfig(data_root=tmp_path)
    container = ServiceContainer(cfg, engine=engine, service_overrides=dict(overrides or {}))
    return TestClient(create_app(container, config=cfg))


def _seed_scope_actor(engine: Any) -> tuple[str, str]:
    scope_id, actor_id = str(uuid.uuid4()), str(uuid.uuid4())
    now = datetime.now(UTC)
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO core.scopes (scope_id, scope_type, name, policy_json,"
                " created_event_seq, recorded_at)"
                " VALUES (:sid, 'project', 'console-scope', '{}'::jsonb, 1, :now)"
            ),
            {"sid": scope_id, "now": now},
        )
        conn.execute(
            text(
                "INSERT INTO core.actors (actor_id, scope_id, actor_type, display_name,"
                " external_key, created_event_seq, recorded_at)"
                " VALUES (:aid, :sid, 'user', 'Console User', :key, 1, :now)"
            ),
            {"aid": actor_id, "sid": scope_id, "key": f"u-{uuid.uuid4()}", "now": now},
        )
    return scope_id, actor_id


def _seed_proposal(engine: Any, scope_id: str, actor_id: str, *, status: str = "approval_pending") -> str:
    proposal_id, operation_id = str(uuid.uuid4()), str(uuid.uuid4())
    target_id = str(uuid.uuid4())
    now = datetime.now(UTC)
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO evolution.proposals (proposal_id, scope_id, trigger_json,"
                " baseline_seq, target_summary_json, risk_level, status,"
                " rejection_criteria_json, candidate_hash, dedupe_key, created_by_actor_id,"
                " created_event_seq, recorded_at)"
                " VALUES (:pid, :sid, '{}'::jsonb, 5, '{}'::jsonb, 'R2', :status,"
                " '[]'::jsonb, :hash, :dedupe, :aid, 2, :now)"
            ),
            {
                "pid": proposal_id, "sid": scope_id, "status": status,
                "hash": "a" * 64, "dedupe": f"d-{uuid.uuid4()}", "aid": actor_id, "now": now,
            },
        )
        conn.execute(
            text(
                "INSERT INTO evolution.operations (operation_id, proposal_id, ordinal, operator,"
                " target_type, target_id, expected_head_json, operation_payload_json,"
                " operation_hash, compensation_hint_json, event_seq, recorded_at)"
                " VALUES (:oid, :pid, 0, 'revise', 'claim', :tid, :expected, '{}'::jsonb,"
                " :ohash, '{}'::jsonb,"
                " (SELECT COALESCE(MAX(event_seq), 0) + 1 FROM evolution.operations), :now)"
            ),
            {
                "oid": operation_id, "pid": proposal_id, "tid": target_id,
                "expected": '{"version_no": 1}', "ohash": "b" * 64, "now": now,
            },
        )
    return proposal_id


# --------------------------------------------------------------------------- #
# Page & read-only views
# --------------------------------------------------------------------------- #
def test_console_page_served(tmp_path: Any) -> None:
    resp = _client(tmp_path).get("/console")
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/html")
    body = resp.text
    assert "Minimal Console" in body
    assert "permission_grant" not in body  # Console must not inject privilege-granting semantics
    assert "/console/api/proposals" in body


def test_list_proposals_with_scope_filter(tmp_path: Any, db_engine: Any) -> None:
    scope_id, actor_id = _seed_scope_actor(db_engine)
    other_scope, other_actor = _seed_scope_actor(db_engine)
    proposal_id = _seed_proposal(db_engine, scope_id, actor_id)
    _seed_proposal(db_engine, other_scope, other_actor)

    client = _client(tmp_path, engine=db_engine)
    data = client.get("/console/api/proposals", params={"scope_id": scope_id}).json()
    ids = [p["proposal_id"] for p in data["proposals"]]
    assert proposal_id in ids
    assert len(ids) == 1
    row = data["proposals"][0]
    assert row["status"] == "approval_pending"
    assert row["risk_level"] == "R2"


def test_proposal_detail_diff_marks_moved_head(
    tmp_path: Any, db_engine: Any, monkeypatch: Any
) -> None:
    scope_id, actor_id = _seed_scope_actor(db_engine)
    proposal_id = _seed_proposal(db_engine, scope_id, actor_id)

    # Current head advanced to version 2 (evaluation baseline moved -> must re-evaluate, §13.7)
    def fake_head(session: Any, target_type: str, target_id: str) -> dict[str, Any]:
        return {"claim_version_id": str(uuid.uuid4()), "version_no": 2}

    monkeypatch.setattr(console_routes, "_current_head", fake_head)
    client = _client(tmp_path, engine=db_engine)
    detail = client.get(f"/console/api/proposals/{proposal_id}").json()
    assert detail["proposal"]["proposal_id"] == proposal_id
    op = detail["operations"][0]
    assert op["operator"] == "revise"
    assert op["changed"] is True


def test_proposal_detail_unknown_id(tmp_path: Any, db_engine: Any) -> None:
    client = _client(tmp_path, engine=db_engine)
    resp = client.get(f"/console/api/proposals/{uuid.uuid4()}")
    assert resp.status_code == 400  # VALIDATION_FAILED (proposal not found; leaks no extra info)


# --------------------------------------------------------------------------- #
# Command endpoints: delegation & degradation
# --------------------------------------------------------------------------- #
class FakeEvolutionService:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    def decide(self, req: Any) -> CommandOutcome:
        self.calls.append(("decide", req))
        return CommandOutcome(
            command_id=str(uuid.uuid4()), resource_ids={"proposal_id": req.proposal_id},
            event_seq=9, idempotency_key=req.idempotency_key,
        )

    def commit(self, proposal_id: str, req: Any) -> CommandOutcome:
        self.calls.append(("commit", (proposal_id, req)))
        return CommandOutcome(
            command_id=str(uuid.uuid4()), resource_ids={"proposal_id": proposal_id},
            event_seq=10, idempotency_key=req.idempotency_key,
        )

    def request_reversal(self, req: Any) -> CommandOutcome:
        self.calls.append(("reversal", req))
        return CommandOutcome(
            command_id=str(uuid.uuid4()),
            resource_ids={"reversal_proposal_id": str(uuid.uuid4())},
            event_seq=11, idempotency_key=req.idempotency_key,
        )

    def propose(self, req: Any) -> CommandOutcome:  # pragma: no cover - unused
        raise AssertionError

    def get_proposal(self, proposal_id: str) -> dict[str, Any]:  # pragma: no cover - unused
        raise AssertionError


class FakeMemoryCommand:
    def __init__(self) -> None:
        self.calls: list[Any] = []

    def pin_target(self, req: Any) -> CommandOutcome:
        self.calls.append(req)
        return CommandOutcome(
            command_id=str(uuid.uuid4()), resource_ids={"pin_assertion_id": str(uuid.uuid4())},
            event_seq=12, idempotency_key=req.idempotency_key,
        )


def test_console_decide_delegates_and_503(tmp_path: Any) -> None:
    fake = FakeEvolutionService()
    client = _client(tmp_path, overrides={"evolution": fake})
    body = {
        "scope_id": str(uuid.uuid4()), "actor_id": str(uuid.uuid4()),
        "idempotency_key": "k1", "decision": "approved", "reason": "evaluation passed",
    }
    proposal_id = str(uuid.uuid4())
    resp = client.post(f"/console/api/proposals/{proposal_id}/decide", json=body)
    assert resp.status_code == 200
    assert resp.json()["event_seq"] == 9
    assert fake.calls and fake.calls[0][1].proposal_id == proposal_id

    # Missing service -> 503 CAPABILITY_UNAVAILABLE (consistent with protocol routes)
    bare = _client(tmp_path, overrides={"evolution": None})
    resp = bare.post(f"/console/api/proposals/{proposal_id}/decide", json=body)
    assert resp.status_code == 503
    assert resp.json()["error_code"] == "CAPABILITY_UNAVAILABLE"


def test_console_pin_and_reversal_delegate(tmp_path: Any) -> None:
    fake_evo = FakeEvolutionService()
    fake_cmd = FakeMemoryCommand()
    client = _client(tmp_path, overrides={"evolution": fake_evo, "memory_command": fake_cmd})

    pin_body = {
        "scope_id": str(uuid.uuid4()), "actor_id": str(uuid.uuid4()),
        "idempotency_key": "pin-1", "target_type": "claim",
        "target_id": str(uuid.uuid4()), "pin_status": "pinned", "reason": "user confirmed",
    }
    resp = client.post("/console/api/pins", json=pin_body)
    assert resp.status_code == 200
    assert fake_cmd.calls and fake_cmd.calls[0].pin_status == "pinned"

    rev_body = {
        "scope_id": str(uuid.uuid4()), "actor_id": str(uuid.uuid4()),
        "idempotency_key": "rev-1", "original_proposal_id": str(uuid.uuid4()),
        "reason": "impact exceeded expectations", "emergency": False,
    }
    resp = client.post("/console/api/reversals", json=rev_body)
    assert resp.status_code == 200
    assert any(call[0] == "reversal" for call in fake_evo.calls)
