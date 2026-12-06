"""Memory command and query routes (Design Spec §8.3/§8.4/§8.5 memory formation, §5.6 contract).

Synchronous canonical commands (claim, evidence, belief, pin, quarantine) and memory queries.
Commands return `CommandOutcome`; queries return view dicts.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse

from agent_memory.api.routes import require_service
from agent_memory.application.dto import (
    AddEvidenceLinkRequest,
    AppendClaimVersionRequest,
    CommandOutcome,
    CreateClaimRequest,
    PinTargetRequest,
    QuarantineSourceRequest,
    RecomputeBeliefRequest,
)

router = APIRouter(prefix="/memory", tags=["memory"])


def _command_response(outcome: CommandOutcome) -> JSONResponse:
    """Return CommandOutcome for synchronous commands (Design Spec §5.6)."""
    return JSONResponse(status_code=200, content=outcome.model_dump(mode="json"))


# --------------------------------------------------------------------------- #
# Commands
# --------------------------------------------------------------------------- #


@router.post("/claims", response_model=CommandOutcome)
def create_claim(req: CreateClaimRequest, request: Request) -> JSONResponse:
    service = require_service(request, "memory_command", "Capture & Memory Command Service")
    return _command_response(service.create_claim(req))


@router.post("/claim-versions", response_model=CommandOutcome)
def append_claim_version(req: AppendClaimVersionRequest, request: Request) -> JSONResponse:
    service = require_service(request, "memory_command", "Capture & Memory Command Service")
    return _command_response(service.append_claim_version(req))


@router.post("/evidence-links", response_model=CommandOutcome)
def add_evidence_link(req: AddEvidenceLinkRequest, request: Request) -> JSONResponse:
    service = require_service(request, "memory_command", "Capture & Memory Command Service")
    return _command_response(service.add_evidence_link(req))


@router.post("/beliefs/recompute", response_model=CommandOutcome)
def recompute_belief(req: RecomputeBeliefRequest, request: Request) -> JSONResponse:
    service = require_service(request, "memory_command", "Capture & Memory Command Service")
    return _command_response(service.recompute_belief(req))


@router.post("/sources/quarantine", response_model=CommandOutcome)
def quarantine_source(req: QuarantineSourceRequest, request: Request) -> JSONResponse:
    service = require_service(request, "memory_command", "Capture & Memory Command Service")
    return _command_response(service.quarantine_source(req))


@router.post("/pins", response_model=CommandOutcome)
def pin_target(req: PinTargetRequest, request: Request) -> JSONResponse:
    service = require_service(request, "memory_command", "Capture & Memory Command Service")
    return _command_response(service.pin_target(req))


# --------------------------------------------------------------------------- #
# Queries
# --------------------------------------------------------------------------- #


@router.get("/claims/{claim_id}")
def get_claim(claim_id: str, request: Request) -> dict[str, Any]:
    service = require_service(request, "memory_query", "Memory Query Service")
    return service.get_claim(claim_id)


@router.get("/claims")
def list_claims(
    request: Request,
    scope_id: str = Query(..., description="Target scope ID"),
    subject_key: str | None = Query(None, description="Subject key (optional)"),
) -> list[dict[str, Any]]:
    service = require_service(request, "memory_query", "Memory Query Service")
    return service.list_claims(scope_id, subject_key=subject_key)


@router.get("/segments/{segment_id}")
def get_segment_text(segment_id: str, request: Request) -> dict[str, Any]:
    service = require_service(request, "memory_query", "Memory Query Service")
    return service.get_segment_text(segment_id)


@router.get("/beliefs/{claim_id}")
def get_current_belief(claim_id: str, request: Request) -> dict[str, Any]:
    service = require_service(request, "memory_query", "Memory Query Service")
    return service.get_current_belief(claim_id)
