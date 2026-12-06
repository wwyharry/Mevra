"""Evolution control-plane routes (Design Spec §13, §5.6 command outcome contract).

Protocol routes with 503 CAPABILITY_UNAVAILABLE degradation when the service is absent.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from agent_memory.api.routes import require_service
from agent_memory.application.dto import (
    ApproveProposalRequest,
    CommandOutcome,
    CommandRequest,
    ProposeEvolutionRequest,
    RequestReversalRequest,
)
from agent_memory.domain.errors import ValidationError

router = APIRouter(prefix="/evolution", tags=["evolution"])


def _command_response(outcome: CommandOutcome) -> JSONResponse:
    """Return CommandOutcome for synchronous commands (Design Spec §5.6)."""
    return JSONResponse(status_code=200, content=outcome.model_dump(mode="json"))


@router.post("/proposals", response_model=CommandOutcome)
def propose(req: ProposeEvolutionRequest, request: Request) -> JSONResponse:
    """Submit an evolution proposal (Design Spec §13.1)."""
    service = require_service(request, "evolution", "Evolution Proposal Service")
    return _command_response(service.propose(req))


@router.get("/proposals/{proposal_id}")
def get_proposal(proposal_id: str, request: Request) -> dict[str, Any]:
    """Fetch proposal status (Design Spec §13 evolution control view)."""
    service = require_service(request, "evolution", "Evolution Proposal Service")
    return service.get_proposal(proposal_id)


@router.post("/proposals/{proposal_id}/decisions", response_model=CommandOutcome)
def decide(proposal_id: str, req: ApproveProposalRequest, request: Request) -> JSONResponse:
    """Record an approval decision (Design Spec §13: approved/rejected/scope_reduced/changes_requested)."""
    service = require_service(request, "evolution", "Evolution Proposal Service")
    if req.proposal_id != proposal_id:
        # Path ID differs from body ID -> validation error (Design Spec §5.6 VALIDATION_FAILED)
        raise ValidationError(
            "proposal_id in path does not match request body",
            context={"path_proposal_id": proposal_id, "body_proposal_id": req.proposal_id},
        )
    return _command_response(service.decide(req))


@router.post("/proposals/{proposal_id}/commit", response_model=CommandOutcome)
def commit(proposal_id: str, req: CommandRequest, request: Request) -> JSONResponse:
    """Commit and execute an approved proposal (Design Spec §13)."""
    service = require_service(request, "evolution", "Evolution Proposal Service")
    return _command_response(service.commit(proposal_id, req))


@router.post("/reversals", response_model=CommandOutcome)
def request_reversal(req: RequestReversalRequest, request: Request) -> JSONResponse:
    """Request a proposal reversal (Design Spec §13)."""
    service = require_service(request, "evolution", "Evolution Proposal Service")
    return _command_response(service.request_reversal(req))
