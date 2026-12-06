"""Deletion routes (Design Spec §15 authorized deletion, §5.6 async command contract).

Deletion is an asynchronous command returning 202 + `AsyncCommandOutcome` (Design Spec §5.6);
deletion reports are queried via `DeletionCommandServiceProto.get_deletion_report`.
Degrades to 503 `CAPABILITY_UNAVAILABLE` when the service is absent.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from agent_memory.api.routes import require_service
from agent_memory.application.dto import AsyncCommandOutcome, RequestDeletionRequest

router = APIRouter(prefix="/deletion", tags=["deletion"])


@router.post("/requests", response_model=AsyncCommandOutcome, status_code=202)
def request_deletion(req: RequestDeletionRequest, request: Request) -> JSONResponse:
    """Submit an asynchronous deletion request (202 + job_id, Design Spec §5.6/§15)."""
    service = require_service(request, "deletion", "Authorized Deletion Service")
    outcome = service.request_deletion(req)
    return JSONResponse(status_code=202, content=outcome.model_dump(mode="json"))


@router.get("/requests/{deletion_request_id}")
def get_deletion_report(deletion_request_id: str, request: Request) -> dict[str, Any]:
    """Fetch a deletion propagation and verification report (Design Spec §15)."""
    service = require_service(request, "deletion", "Authorized Deletion Service")
    return service.get_deletion_report(deletion_request_id)
