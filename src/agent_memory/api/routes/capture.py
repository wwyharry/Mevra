"""Capture command routes (Design Spec §8.1 experience capture, §5.6 command outcome contract).

Six synchronous canonical commands (scope, actor, source, artifact, episode, observation),
each returning a `CommandOutcome` (Design Spec §5.6).
"""

from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from agent_memory.api.routes import require_service
from agent_memory.application.dto import (
    CaptureArtifactRequest,
    CommandOutcome,
    CreateEpisodeRequest,
    CreateScopeRequest,
    RecordObservationRequest,
    RegisterActorRequest,
    RegisterSourceRequest,
)

router = APIRouter(prefix="/capture", tags=["capture"])


def _command_response(outcome: CommandOutcome) -> JSONResponse:
    """Return CommandOutcome for synchronous commands (Design Spec §5.6)."""
    return JSONResponse(status_code=200, content=outcome.model_dump(mode="json"))


@router.post("/scopes", response_model=CommandOutcome)
def create_scope(req: CreateScopeRequest, request: Request) -> JSONResponse:
    service = require_service(request, "memory_command", "Capture & Memory Command Service")
    return _command_response(service.create_scope(req))


@router.post("/actors", response_model=CommandOutcome)
def register_actor(req: RegisterActorRequest, request: Request) -> JSONResponse:
    service = require_service(request, "memory_command", "Capture & Memory Command Service")
    return _command_response(service.register_actor(req))


@router.post("/sources", response_model=CommandOutcome)
def register_source(req: RegisterSourceRequest, request: Request) -> JSONResponse:
    service = require_service(request, "memory_command", "Capture & Memory Command Service")
    return _command_response(service.register_source(req))


@router.post("/artifacts", response_model=CommandOutcome)
def capture_artifact(req: CaptureArtifactRequest, request: Request) -> JSONResponse:
    service = require_service(request, "memory_command", "Capture & Memory Command Service")
    return _command_response(service.capture_artifact(req))


@router.post("/episodes", response_model=CommandOutcome)
def create_episode(req: CreateEpisodeRequest, request: Request) -> JSONResponse:
    service = require_service(request, "memory_command", "Capture & Memory Command Service")
    return _command_response(service.create_episode(req))


@router.post("/observations", response_model=CommandOutcome)
def record_observation(req: RecordObservationRequest, request: Request) -> JSONResponse:
    service = require_service(request, "memory_command", "Capture & Memory Command Service")
    return _command_response(service.record_observation(req))
