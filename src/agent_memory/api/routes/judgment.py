"""Judgment, verification, and attribution routes (Design Spec §11.1–§11.4, §5.6 command contract).

Protocol routes with 503 CAPABILITY_UNAVAILABLE degradation when the service is absent.
"""

from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from agent_memory.api.routes import require_service
from agent_memory.application.dto import (
    AttributeOutcomeRequest,
    CommandOutcome,
    RecordOutcomeRequest,
    RegisterJudgmentRequest,
    RegisterVerificationPlanRequest,
)

router = APIRouter(prefix="/judgments", tags=["judgment"])


def _command_response(outcome: CommandOutcome) -> JSONResponse:
    """Return CommandOutcome for synchronous commands (Design Spec §5.6)."""
    return JSONResponse(status_code=200, content=outcome.model_dump(mode="json"))


@router.post("", response_model=CommandOutcome)
def register_judgment(req: RegisterJudgmentRequest, request: Request) -> JSONResponse:
    """Register a judgment (Design Spec §11.1)."""
    service = require_service(request, "judgment", "Judgment & Verification Service")
    return _command_response(service.register_judgment(req))


@router.post("/verification-plans", response_model=CommandOutcome)
def register_verification_plan(
    req: RegisterVerificationPlanRequest, request: Request
) -> JSONResponse:
    """Register a verification plan (Design Spec §11.2)."""
    service = require_service(request, "judgment", "Judgment & Verification Service")
    return _command_response(service.register_verification_plan(req))


@router.post("/outcomes", response_model=CommandOutcome)
def record_outcome(req: RecordOutcomeRequest, request: Request) -> JSONResponse:
    """Record an observed outcome (Design Spec §11.3 outcome adapter)."""
    service = require_service(request, "judgment", "Judgment & Verification Service")
    return _command_response(service.record_outcome(req))


@router.post("/attribution", response_model=CommandOutcome)
def attribute_outcome(req: AttributeOutcomeRequest, request: Request) -> JSONResponse:
    """Run three-layer outcome attribution (Design Spec §11.4)."""
    service = require_service(request, "judgment", "Judgment & Verification Service")
    return _command_response(service.attribute_outcome(req))
