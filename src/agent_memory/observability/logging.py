"""Structured logging (Design Spec §18.1 Logging & Tracing).

- Supports both JSON lines and `key=value` output encoded in UTF-8;
- Propagates `correlation_id` / `causation_id` via `contextvars` (`bind_correlation` context manager);
- Omits content and secrets by default: when `log_content_disabled=True`, content fields such as
  `payload` and `content` are redacted; credentials and model API keys are always redacted in
  standard application logs (Design Spec §18.1);
- Unified fields: `time`, `level`, `component`, `operation`, `result`, plus locating fields
  `event_seq`, `job_id`, `attempt_id`, `fence_token`, and `proposal_id`;
- Content and secrets default to logging hashes or object IDs only (callers pass `content_hash`).
"""

from __future__ import annotations

import contextvars
import json
import re
import sys
import threading
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, UTC
from typing import IO, Any

#: Context variable for `correlation_id` (Design Spec §18.1: links requests, events, and jobs)
_CORRELATION_ID: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "agent_memory_correlation_id", default=None
)
#: Context variable for `causation_id` (captures causal lineage between events)
_CAUSATION_ID: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "agent_memory_causation_id", default=None
)

#: Standard redaction placeholder for sensitive values
REDACTED = "[redacted]"

#: Content fields redacted when `log_content_disabled=True` (Design Spec §18.1)
CONTENT_FIELDS: frozenset[str] = frozenset(
    {
        "payload",
        "content",
        "text",
        "body",
        "document",
        "document_text",
        "context_package",
        "contextpackage",
        "original_text",
        "raw_content",
    }
)

#: Secret and credential fields (always redacted in standard application logs; Design Spec §18.1)
SECRET_FIELDS: frozenset[str] = frozenset(
    {
        "secret",
        "secrets",
        "token",
        "password",
        "passwd",
        "api_key",
        "apikey",
        "authorization",
        "credential",
        "credentials",
        "dsn",
        "kek",
        "dek",
        "private_key",
    }
)

#: Locating fields that are never redacted (`fence_token` is a lease counter, not a secret; §18.1)
LOCATING_FIELDS: frozenset[str] = frozenset(
    {
        "event_seq",
        "job_id",
        "attempt_id",
        "fence_token",
        "proposal_id",
        "correlation_id",
        "causation_id",
    }
)

#: Fixed ordering for unified fields (additional fields follow in caller order)
_UNIFIED_FIELD_ORDER: tuple[str, ...] = (
    "time",
    "level",
    "component",
    "operation",
    "result",
    "correlation_id",
    "causation_id",
)

_LEVELS: dict[str, int] = {"DEBUG": 10, "INFO": 20, "WARNING": 30, "ERROR": 40}

_BARE_VALUE_RE = re.compile(r"^[A-Za-z0-9_.:/-]+$")


def current_correlation_id() -> str | None:
    """Return the `correlation_id` bound to the current context."""
    return _CORRELATION_ID.get()


def current_causation_id() -> str | None:
    """Return the `causation_id` bound to the current context."""
    return _CAUSATION_ID.get()


@contextmanager
def bind_correlation(correlation_id: str, causation_id: str | None = None) -> Iterator[None]:
    """Bind `correlation_id` and `causation_id` to the current context (Design Spec §18.1).

    Restores previous values on exit so nested bindings are safe; propagates automatically
    to child tasks via `contextvars`.
    """
    cid_token = _CORRELATION_ID.set(correlation_id)
    caid_token = _CAUSATION_ID.set(causation_id)
    try:
        yield
    finally:
        _CORRELATION_ID.reset(cid_token)
        _CAUSATION_ID.reset(caid_token)


def filter_fields(
    fields: Mapping[str, Any],
    *,
    log_content_disabled: bool = True,
) -> dict[str, Any]:
    """Redact content and secret fields (Design Spec §18.1).

    - When `log_content_disabled=True`, content fields (`payload`, `content`, ...) become `[redacted]`;
    - Secret and credential fields are always replaced with `[redacted]`;
    - Locating fields (`event_seq`, `job_id`, `attempt_id`, `fence_token`, `proposal_id`) are never redacted.
    """
    out: dict[str, Any] = {}
    for key, value in fields.items():
        lowered = key.lower()
        if lowered in LOCATING_FIELDS:
            out[key] = value
        elif lowered in SECRET_FIELDS:
            out[key] = REDACTED
        elif lowered in CONTENT_FIELDS and log_content_disabled:
            out[key] = REDACTED
        else:
            out[key] = value
    return out


@dataclass(frozen=True)
class LogConfig:
    """Logging configuration (Observability config group; Design Spec §17.2)."""

    level: str = "INFO"
    format: str = "json"  # "json" | "kv"
    log_content_disabled: bool = True  # Redact content by default (Design Spec §18.1)
    stream: IO[str] | None = None  # Defaults to sys.stderr; tests inject StringIO

    def resolved_stream(self) -> IO[str]:
        return sys.stderr if self.stream is None else self.stream


@dataclass
class StructuredLogger:
    """Structured logger emitting unified and correlation fields as JSON lines or `key=value`."""

    component: str
    config: LogConfig = field(default_factory=LogConfig)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def _enabled(self, level: str) -> bool:
        return _LEVELS[level] >= _LEVELS.get(self.config.level.upper(), 20)

    def log(
        self,
        level: str,
        operation: str,
        result: str,
        **fields: Any,
    ) -> dict[str, Any] | None:
        """Emit a structured log record. Returns the record dict, or None if filtered by level.

        Unified fields (`time`, `level`, `component`, `operation`, `result`) plus locating and
        correlation fields are populated from arguments and `contextvars` (Design Spec §18.1).
        """
        level = level.upper()
        if not self._enabled(level):
            return None
        safe_fields = filter_fields(fields, log_content_disabled=self.config.log_content_disabled)
        record: dict[str, Any] = {
            "time": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "level": level,
            "component": self.component,
            "operation": operation,
            "result": result,
            "correlation_id": current_correlation_id(),
            "causation_id": current_causation_id(),
        }
        for key, value in safe_fields.items():
            record[key] = value
        line = _format_record(record, self.config.format)
        with self._lock:
            stream = self.config.resolved_stream()
            stream.write(line + "\n")
            stream.flush()
        return record

    def debug(self, operation: str, result: str, **fields: Any) -> dict[str, Any] | None:
        return self.log("DEBUG", operation, result, **fields)

    def info(self, operation: str, result: str, **fields: Any) -> dict[str, Any] | None:
        return self.log("INFO", operation, result, **fields)

    def warning(self, operation: str, result: str, **fields: Any) -> dict[str, Any] | None:
        return self.log("WARNING", operation, result, **fields)

    def error(self, operation: str, result: str, **fields: Any) -> dict[str, Any] | None:
        return self.log("ERROR", operation, result, **fields)


def _format_record(record: Mapping[str, Any], fmt: str) -> str:
    """Serialize a log record. JSON lines preserve readable UTF-8 (`ensure_ascii=False`)."""
    if fmt == "kv":
        parts: list[str] = []
        ordered = list(_UNIFIED_FIELD_ORDER) + [
            k for k in record if k not in _UNIFIED_FIELD_ORDER
        ]
        for key in ordered:
            if key not in record:
                continue
            value = record[key]
            if value is None:
                rendered = ""
            elif isinstance(value, str) and _BARE_VALUE_RE.match(value):
                rendered = value
            else:
                rendered = json.dumps(value, ensure_ascii=False, default=str)
            parts.append(f"{key}={rendered}")
        return " ".join(parts)
    return json.dumps(record, ensure_ascii=False, default=str)


def get_logger(
    component: str,
    *,
    config: LogConfig | None = None,
) -> StructuredLogger:
    """Return a logger for `component`, falling back to global configuration (`configure_logging`)."""
    return StructuredLogger(component=component, config=config or _GLOBAL_CONFIG)


_GLOBAL_CONFIG = LogConfig()


def configure_logging(
    *,
    level: str = "INFO",
    format: str = "json",
    log_content_disabled: bool = True,
    stream: IO[str] | None = None,
) -> LogConfig:
    """Configure global logging (Design Spec §17.2 Observability group) and return the active config."""
    global _GLOBAL_CONFIG
    if format not in ("json", "kv"):
        raise ValueError(f"unsupported log format: {format!r}")
    _GLOBAL_CONFIG = LogConfig(
        level=level,
        format=format,
        log_content_disabled=log_content_disabled,
        stream=stream,
    )
    return _GLOBAL_CONFIG
