"""Minimal Console (M4 deliverable: diff inspection, approve/reject, pin, reversal).

Design constraints (Design Spec §2.2, §13, §15.1):
- Served on local loopback only (no remote exposure); the console displays **data**, not
  instructions;
- All writes go through DTO protocol services (api -> application); the console never
  writes directly to canonical tables;
- Read-only audit views query canonical/evolution tables directly without mutating any records.

Routes:
- GET  /console                             Console web page
- GET  /console/api/proposals               List proposals (filtered by scope_id/status)
- GET  /console/api/proposals/{id}          Proposal detail + op diffs + evaluations/approvals
- POST /console/api/proposals/{id}/decide   Approve or reject a proposal
- POST /console/api/proposals/{id}/commit   Commit an approved proposal
- POST /console/api/reversals               Request a reversal
- POST /console/api/pins                    Pin or unpin a target
- GET  /console/api/claims/{id}             Claim semantic view (versions/evidence/belief)
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field
from sqlalchemy import select, text

from agent_memory.api.routes import get_container, require_service
from agent_memory.application.dto import (
    ApproveProposalRequest,
    CommandOutcome,
    PinTargetRequest,
    RequestReversalRequest,
)
from agent_memory.domain.errors import ValidationError
from agent_memory.infrastructure.db.models_evolution import (
    Approval,
    Evaluation,
    EvaluationMetric,
    ImpactAnalysis,
    Operation,
    Proposal,
)

router = APIRouter(prefix="/console", tags=["console"])

_PAGE: str | None = None


def _load_page() -> str:
    global _PAGE
    if _PAGE is None:
        from importlib import resources

        _PAGE = (
            resources.files("agent_memory.api")
            .joinpath("static", "console.html")
            .read_text(encoding="utf-8")
        )
    return _PAGE


class DecideBody(BaseModel):
    scope_id: str
    actor_id: str
    idempotency_key: str
    decision: str
    reason: str = ""
    approved_risk_level: str | None = None
    conditions_json: dict[str, Any] = Field(default_factory=dict)


class CommitBody(BaseModel):
    scope_id: str
    actor_id: str
    idempotency_key: str


class ReversalBody(BaseModel):
    scope_id: str
    actor_id: str
    idempotency_key: str
    original_proposal_id: str
    reason: str
    emergency: bool = False


class PinBody(BaseModel):
    scope_id: str
    actor_id: str
    idempotency_key: str
    target_type: str
    target_id: str
    pin_status: str = "pinned"
    reason: str = ""


def _rows(session: Any, stmt: Any) -> list[dict[str, Any]]:
    return [dict(row._mapping) for row in session.execute(stmt).all()]


def _jsonable(value: Any) -> Any:
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


@router.get("", response_class=HTMLResponse)
def console_page() -> HTMLResponse:
    """Minimal console page (loopback access only)."""
    return HTMLResponse(_load_page())


@router.get("/api/proposals")
def list_proposals(
    request: Request,
    scope_id: str | None = None,
    status: str | None = None,
    limit: int = 100,
) -> dict[str, Any]:
    container = get_container(request)
    stmt = select(Proposal).order_by(Proposal.recorded_at.desc()).limit(min(max(limit, 1), 500))
    if scope_id:
        stmt = stmt.where(Proposal.scope_id == scope_id)
    if status:
        stmt = stmt.where(Proposal.status == status)
    with container.session_factory() as session:
        rows = session.execute(stmt).scalars().all()
        return {
            "proposals": [
                {
                    "proposal_id": str(p.proposal_id),
                    "scope_id": str(p.scope_id),
                    "status": p.status,
                    "risk_level": p.risk_level,
                    "candidate_hash": p.candidate_hash,
                    "baseline_seq": p.baseline_seq,
                    "trigger_json": dict(p.trigger_json or {}),
                    "recorded_at": _jsonable(p.recorded_at),
                }
                for p in rows
            ]
        }


@router.get("/api/proposals/{proposal_id}")
def proposal_detail(proposal_id: str, request: Request) -> dict[str, Any]:
    """Proposal detail: operations, head diffs, evaluation panels, approvals (§13.6/§13.7)."""
    container = get_container(request)
    with container.session_factory() as session:
        proposal = session.get(Proposal, proposal_id)
        if proposal is None:
            raise ValidationError("Proposal does not exist", context={"proposal_id": proposal_id})
        operations = session.execute(
            select(Operation)
            .where(Operation.proposal_id == proposal_id)
            .order_by(Operation.ordinal)
        ).scalars().all()

        # Diff inspection: compare expected_head_json vs. current target head (head change requires re-eval)
        diffs: list[dict[str, Any]] = []
        for op in operations:
            expected = dict(op.expected_head_json or {})
            current = _current_head(session, str(op.target_type), str(op.target_id))
            expected_head = {
                k: v for k, v in expected.items() if "version" in k or "head" in k or "no" in k
            }
            diffs.append(
                {
                    "ordinal": op.ordinal,
                    "operator": op.operator,
                    "target_type": op.target_type,
                    "target_id": str(op.target_id),
                    "expected_head": expected_head,
                    "current_head": current,
                    "changed": bool(expected_head) and current is not None and (
                        str(expected_head.get("version_no", "")) != str(current.get("version_no", ""))
                        and str(expected_head.get("claim_version_id", "")) !=
                        str(current.get("claim_version_id", ""))
                    ),
                    "compensation_hint_json": dict(op.compensation_hint_json or {}),
                }
            )

        evaluations = session.execute(
            select(Evaluation)
            .where(Evaluation.proposal_id == proposal_id)
            .order_by(Evaluation.recorded_at.desc())
            .limit(3)
        ).scalars().all()
        eval_blocks: list[dict[str, Any]] = []
        for ev in evaluations:
            metrics = session.execute(
                select(EvaluationMetric).where(EvaluationMetric.evaluation_id == ev.evaluation_id)
            ).scalars().all()
            eval_blocks.append(
                {
                    "evaluation_id": str(ev.evaluation_id),
                    "overall_decision": ev.overall_decision,
                    "candidate_hash": ev.candidate_hash,
                    "utility_gate_json": dict(ev.utility_gate_json or {}),
                    "trust_gate_json": dict(ev.trust_gate_json or {}),
                    "invariant_gate_json": dict(ev.invariant_gate_json or {}),
                    "metrics": [
                        {
                            "panel": m.panel,
                            "metric_name": m.metric_name,
                            "baseline_value": _jsonable(m.baseline_value),
                            "candidate_value": _jsonable(m.candidate_value),
                            "gate_result": m.gate_result,
                        }
                        for m in metrics
                    ],
                }
            )

        approvals = session.execute(
            select(Approval)
            .where(Approval.proposal_id == proposal_id)
            .order_by(Approval.recorded_at.desc())
        ).scalars().all()
        impact = session.execute(
            select(ImpactAnalysis)
            .where(ImpactAnalysis.proposal_id == proposal_id)
            .order_by(ImpactAnalysis.recorded_at.desc())
            .limit(1)
        ).scalar_one_or_none()

        return {
            "proposal": {
                "proposal_id": str(proposal.proposal_id),
                "scope_id": str(proposal.scope_id),
                "status": proposal.status,
                "risk_level": proposal.risk_level,
                "candidate_hash": proposal.candidate_hash,
                "baseline_seq": proposal.baseline_seq,
                "rejection_criteria_json": list(proposal.rejection_criteria_json or []),
                "trigger_json": dict(proposal.trigger_json or {}),
            },
            "operations": diffs,
            "evaluations": eval_blocks,
            "approvals": [
                {
                    "approval_id": str(a.approval_id),
                    "decision": a.decision,
                    "approved_risk_level": a.approved_risk_level,
                    "approved_candidate_hash": a.approved_candidate_hash,
                    "reason": a.reason,
                    "recorded_at": _jsonable(a.recorded_at),
                }
                for a in approvals
            ],
            "impact": None
            if impact is None
            else {
                "truncated": bool(impact.truncated),
                "node_count": impact.node_count,
                "max_depth": impact.max_depth,
                "omitted_objects_json": list(impact.omitted_objects_json or []),
            },
        }


def _current_head(session: Any, target_type: str, target_id: str) -> dict[str, Any] | None:
    """Fetch current target head (latest ClaimVersion for claims; None for other target types)."""
    if target_type not in ("claim", "claim_version"):
        return None
    if target_type == "claim":
        row = session.execute(
            text(
                "SELECT claim_version_id::text, version_no FROM core.claim_versions"
                " WHERE claim_id = :cid ORDER BY version_no DESC LIMIT 1"
            ),
            {"cid": target_id},
        ).first()
    else:
        row = session.execute(
            text(
                "SELECT claim_version_id::text, version_no FROM core.claim_versions"
                " WHERE claim_version_id = :vid"
            ),
            {"vid": target_id},
        ).first()
    if row is None:
        return None
    return {"claim_version_id": row[0], "version_no": row[1]}


@router.post("/api/proposals/{proposal_id}/decide", response_model=CommandOutcome)
def decide(proposal_id: str, body: DecideBody, request: Request) -> JSONResponse:
    service = require_service(request, "evolution", "Evolution Proposal Service")
    outcome = service.decide(
        ApproveProposalRequest(
            scope_id=body.scope_id,
            actor_id=body.actor_id,
            idempotency_key=body.idempotency_key,
            proposal_id=proposal_id,
            decision=body.decision,
            reason=body.reason,
            approved_risk_level=body.approved_risk_level,
            conditions_json=body.conditions_json,
        )
    )
    return JSONResponse(status_code=200, content=outcome.model_dump(mode="json"))


@router.post("/api/proposals/{proposal_id}/commit", response_model=CommandOutcome)
def commit(proposal_id: str, body: CommitBody, request: Request) -> JSONResponse:
    service = require_service(request, "evolution", "Evolution Proposal Service")
    from agent_memory.application.dto import CommandRequest

    outcome = service.commit(
        proposal_id,
        CommandRequest(
            scope_id=body.scope_id, actor_id=body.actor_id, idempotency_key=body.idempotency_key
        ),
    )
    return JSONResponse(status_code=200, content=outcome.model_dump(mode="json"))


@router.post("/api/reversals", response_model=CommandOutcome)
def request_reversal(body: ReversalBody, request: Request) -> JSONResponse:
    service = require_service(request, "evolution", "Evolution Proposal Service")
    outcome = service.request_reversal(
        RequestReversalRequest(
            scope_id=body.scope_id,
            actor_id=body.actor_id,
            idempotency_key=body.idempotency_key,
            original_proposal_id=body.original_proposal_id,
            reason=body.reason,
            emergency=body.emergency,
        )
    )
    return JSONResponse(status_code=200, content=outcome.model_dump(mode="json"))


@router.post("/api/pins", response_model=CommandOutcome)
def pin(body: PinBody, request: Request) -> JSONResponse:
    service = require_service(request, "memory_command", "Memory Command Service")
    outcome = service.pin_target(
        PinTargetRequest(
            scope_id=body.scope_id,
            actor_id=body.actor_id,
            idempotency_key=body.idempotency_key,
            target_type=body.target_type,
            target_id=body.target_id,
            pin_status=body.pin_status,
            reason=body.reason,
        )
    )
    return JSONResponse(status_code=200, content=outcome.model_dump(mode="json"))


@router.get("/api/claims/{claim_id}")
def claim_view(claim_id: str, request: Request) -> dict[str, Any]:
    service = require_service(request, "memory_query", "Memory Query Service")
    return service.get_claim(claim_id)
