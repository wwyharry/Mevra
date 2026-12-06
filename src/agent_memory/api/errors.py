"""Problem Details error mapping (Design Spec §5.6).

- All errors use `application/problem+json` with at least `type`, `title`, `status`,
  `detail`, `instance`, `error_code`, and `correlation_id`;
- `DomainError` maps via `domain.errors.ERROR_CODES` (`error_code` -> `http_status`/`title`);
- 404 responses always use `RESOURCE_NOT_FOUND` with a fixed detail and empty context so
  existence in another Scope is never leaked (Design Spec §5.6);
- `correlation_id` injection (Design Spec §18.1): prefers the context value bound via
  `observability.logging.bind_correlation`, falls back to `request.state`, and echoes it
  in response headers.
"""

from __future__ import annotations

from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from agent_memory.application.dto import ProblemDetail
from agent_memory.domain.errors import ERROR_CODES, DomainError
from agent_memory.observability.logging import current_correlation_id, get_logger

#: Problem Details media type (Design Spec §5.6)
PROBLEM_MEDIA_TYPE = "application/problem+json"

#: Uniform 404 detail: fixed text + empty context to avoid distinguishing missing vs. cross-scope resources
NOT_FOUND_DETAIL = "Target resource does not exist or is not visible"

#: Transport-layer fallback code for uncategorized server faults outside the §5.6 domain error table
INTERNAL_ERROR_CODE = "INTERNAL_ERROR"

_LOGGER = get_logger("api.errors")


def resolve_correlation_id(request: Request | None = None) -> str | None:
    """Resolve correlation_id (Design Spec §18.1): logging context -> request state -> None."""
    cid = current_correlation_id()
    if cid:
        return cid
    if request is not None:
        value = getattr(request.state, "correlation_id", None)
        if isinstance(value, str):
            return value
    return None


def build_problem(
    *,
    error_code: str,
    detail: str,
    instance: str | None = None,
    correlation_id: str | None = None,
    context: dict[str, Any] | None = None,
    status: int | None = None,
    title: str | None = None,
) -> ProblemDetail:
    """Build a ProblemDetail (Design Spec §5.6).

    Uses title/status from the §5.6 error table when `error_code` is listed; unlisted
    transport-layer codes must explicitly pass `status` and `title`.
    """
    info = ERROR_CODES.get(error_code)
    if info is not None:
        resolved_status = info.http_status if status is None else status
        resolved_title = info.title if title is None else title
    else:
        if status is None or title is None:
            raise ValueError(f"Unlisted error code {error_code!r} must specify status and title")
        resolved_status = status
        resolved_title = title
    return ProblemDetail(
        type="about:blank",
        title=resolved_title,
        status=resolved_status,
        detail=detail,
        instance=instance,
        error_code=error_code,
        correlation_id=correlation_id,
        context=dict(context or {}),
    )


def problem_response(problem: ProblemDetail) -> JSONResponse:
    """Return an `application/problem+json` response (Design Spec §5.6)."""
    return JSONResponse(
        status_code=problem.status,
        content=problem.model_dump(mode="json"),
        media_type=PROBLEM_MEDIA_TYPE,
        headers={"X-Correlation-ID": problem.correlation_id} if problem.correlation_id else None,
    )


def domain_error_to_problem(
    exc: DomainError,
    *,
    instance: str | None = None,
    correlation_id: str | None = None,
) -> ProblemDetail:
    """Convert DomainError to ProblemDetail using the §5.6 error_code -> status/title table.

    `RESOURCE_NOT_FOUND` strictly scrubs detail and context so 404 responses for
    non-existent, cross-scope, and unauthorized resources are identical (Design Spec §5.6).
    """
    if exc.error_code == "RESOURCE_NOT_FOUND":
        return build_problem(
            error_code=exc.error_code,
            detail=NOT_FOUND_DETAIL,
            instance=instance,
            correlation_id=correlation_id,
            context=None,
        )
    return build_problem(
        error_code=exc.error_code,
        detail=exc.detail,
        instance=instance,
        correlation_id=correlation_id,
        context=exc.context,
    )


def _problem_from_request(
    request: Request,
    *,
    error_code: str,
    detail: str,
    context: dict[str, Any] | None = None,
    status: int | None = None,
    title: str | None = None,
) -> ProblemDetail:
    return build_problem(
        error_code=error_code,
        detail=detail,
        instance=str(request.url.path),
        correlation_id=resolve_correlation_id(request),
        context=context,
        status=status,
        title=title,
    )


def _domain_error_handler(request: Request, exc: Exception) -> JSONResponse:
    if not isinstance(exc, DomainError):  # Defensive fallback (dispatcher guarantees type)
        return _unhandled_error_handler(request, exc)
    problem = domain_error_to_problem(
        exc,
        instance=str(request.url.path),
        correlation_id=resolve_correlation_id(request),
    )
    _LOGGER.warning(
        "request_failed",
        "domain_error",
        error_code=exc.error_code,
        http_status=problem.status,
        path=str(request.url.path),
    )
    return problem_response(problem)


def _validation_error_handler(request: Request, exc: Exception) -> JSONResponse:
    if not isinstance(exc, RequestValidationError):  # Defensive fallback
        return _unhandled_error_handler(request, exc)
    # Keep only loc/msg/type without echoing raw input values (Design Spec §18.1: no content/secret leaks)
    errors = [
        {
            "loc": [str(part) for part in item.get("loc", ())],
            "msg": item.get("msg", ""),
            "type": item.get("type", ""),
        }
        for item in exc.errors()
    ]
    problem = _problem_from_request(
        request,
        error_code="VALIDATION_FAILED",
        detail="Request payload or field validation failed",
        context={"errors": errors},
    )
    return problem_response(problem)


def _http_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    if not isinstance(exc, StarletteHTTPException):  # Defensive fallback
        return _unhandled_error_handler(request, exc)
    status = int(exc.status_code)
    detail = exc.detail if isinstance(exc.detail, str) else "Request could not be processed"
    if status == 404:
        problem = _problem_from_request(
            request, error_code="RESOURCE_NOT_FOUND", detail=NOT_FOUND_DETAIL
        )
    elif status == 403:
        problem = _problem_from_request(request, error_code="SCOPE_FORBIDDEN", detail=detail)
    elif 400 <= status < 500:
        problem = _problem_from_request(
            request, error_code="VALIDATION_FAILED", detail=detail, status=status
        )
    else:
        problem = _problem_from_request(
            request,
            error_code=INTERNAL_ERROR_CODE,
            detail="Internal server error",
            status=status,
            title="Internal Server Error",
        )
    return problem_response(problem)


def _unhandled_error_handler(request: Request, exc: Exception) -> JSONResponse:
    _LOGGER.error(
        "request_failed",
        "internal_error",
        path=str(request.url.path),
        error_type=type(exc).__name__,
    )
    problem = _problem_from_request(
        request,
        error_code=INTERNAL_ERROR_CODE,
        detail="Internal server error",
        status=500,
        title="Internal Server Error",
    )
    return problem_response(problem)


def register_exception_handlers(app: FastAPI) -> None:
    """Register unified error handlers (Design Spec §5.6): DomainError, validation, HTTP, unhandled."""
    app.add_exception_handler(DomainError, _domain_error_handler)
    app.add_exception_handler(RequestValidationError, _validation_error_handler)
    app.add_exception_handler(StarletteHTTPException, _http_exception_handler)
    app.add_exception_handler(Exception, _unhandled_error_handler)
