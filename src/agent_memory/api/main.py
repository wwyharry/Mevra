"""FastAPI application assembly (Design Spec §5.6 transport, §18.1 correlation, §17.2 request size limit).

- Request/correlation ID middleware: reads `X-Request-ID`/`X-Correlation-ID` (generates UUID
  when absent), binds `observability.logging.bind_correlation` (Design Spec §18.1), and
  echoes it on the response header;
- Request size limit: rejects payloads whose Content-Length exceeds `api.max_request_bytes`
  (Design Spec §17.2);
- Loopback-only binding by default is enforced by startup checks and the CLI (Design Spec §17.3-11).
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Request, Response

from agent_memory.api.container import ServiceContainer
from agent_memory.api.errors import (
    build_problem,
    problem_response,
    register_exception_handlers,
)
from agent_memory.api.routes import (
    admin,
    capture,
    console,
    deletion,
    evolution,
    judgment,
    memory,
    retrieval,
)
from agent_memory.config import AppConfig, load_config
from agent_memory.observability.logging import bind_correlation

#: Service version (matches package version)
APP_VERSION = "0.1.0"


def create_app(
    container: ServiceContainer | None = None,
    *,
    config: AppConfig | None = None,
) -> FastAPI:
    """Build the FastAPI application. Container is wired lazily without touching the DB (Design Spec §4.3)."""
    if container is not None:
        cfg = config if config is not None else container.config
    else:
        cfg = config if config is not None else load_config()
    if container is None:
        container = ServiceContainer(cfg)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        # Graceful shutdown: release connection pools and other resources (Design Spec §3.6)
        container.close()

    app = FastAPI(
        title="Mevra API",
        version=APP_VERSION,
        description="Mevra — verifiable, replayable, governed epistemic memory engine (Design Spec §5.6)",
        lifespan=lifespan,
    )
    app.state.container = container
    app.state.config = cfg
    register_exception_handlers(app)
    _install_correlation_middleware(app, max_request_bytes=cfg.api.max_request_bytes)

    app.include_router(capture.router)
    app.include_router(memory.router)
    app.include_router(retrieval.router)
    app.include_router(judgment.router)
    app.include_router(evolution.router)
    app.include_router(deletion.router)
    app.include_router(admin.router)
    app.include_router(console.router)
    return app


def _install_correlation_middleware(app: FastAPI, *, max_request_bytes: int) -> None:
    """Request/correlation ID middleware + request size limit (Design Spec §18.1, §17.2)."""

    @app.middleware("http")
    async def correlation_middleware(
        request: Request, call_next: Callable[[Request], Any]
    ) -> Response:
        correlation_id = (
            request.headers.get("x-correlation-id")
            or request.headers.get("x-request-id")
            or str(uuid.uuid4())
        )
        request.state.correlation_id = correlation_id

        content_length = request.headers.get("content-length")
        if content_length is not None:
            try:
                body_size = int(content_length)
            except ValueError:
                body_size = -1
            if body_size < 0 or body_size > max_request_bytes:
                problem = build_problem(
                    error_code="VALIDATION_FAILED",
                    detail=(
                        f"Request body exceeds size limit "
                        f"(max {max_request_bytes} bytes, Design Spec §17.2)"
                    ),
                    instance=str(request.url.path),
                    correlation_id=correlation_id,
                    context={"max_request_bytes": max_request_bytes},
                )
                return problem_response(problem)

        with bind_correlation(correlation_id):
            response = await call_next(request)
        response.headers["X-Correlation-ID"] = correlation_id
        return response
