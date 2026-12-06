"""Retrieval routes (Design Spec §10.1 Recall request, §10.8 ContextPackage, §5.6 degradation).

POST /recall delegates to `RetrievalQueryServiceProto`; degrades to 503
`CAPABILITY_UNAVAILABLE` if absent (synchronously reflected in the capability matrix).
"""

from __future__ import annotations

from fastapi import APIRouter, Request

from agent_memory.api.routes import require_service
from agent_memory.application.dto import ContextPackage, RecallRequest

router = APIRouter(tags=["retrieval"])


@router.post("/recall", response_model=ContextPackage)
def recall(req: RecallRequest, request: Request) -> ContextPackage:
    """Recall (Design Spec §10.1): returns a ContextPackage (§10.8)."""
    service = require_service(request, "retrieval", "Retrieval Service")
    return service.recall(req)
