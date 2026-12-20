"""Structured, correlated logging for Temporal agent jobs.

Every record is emitted as one JSON object per line with a stable schema. The
module is intentionally stdlib-only (apart from the trace helper) so it can be
imported from workflow code inside Temporal's pass-through import block.
"""

from __future__ import annotations

import json
import logging
import re
import sys
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TextIO

from ..tracing import structured_trace_path

MAX_DETAIL_CHARS = 500
REDACTED = "[REDACTED]"

SCHEMA_FIELDS = (
    "timestamp",
    "level",
    "event",
    "message",
    "job_id",
    "tenant_id",
    "workflow_id",
    "workflow_run_id",
    "workflow_type",
    "step_number",
    "activity_name",
    "activity_id",
    "attempt",
    "tool_name",
    "event_id",
    "event_type",
    "approval_id",
    "decision",
    "accepted",
    "reason",
    "status",
    "outcome",
    "publication_id",
    "duplicate",
    "error",
    "details",
)

_SENSITIVE_KEY_RE = re.compile(
    r"(api[_-]?key|secret|token|password|passwd|authorization|credential|"
    r"private[_-]?key|access[_-]?key)",
    re.IGNORECASE,
)

_SECRET_RE = re.compile(
    r"(?i)(?:"
    r"(?:api[_-]?key|secret|token|password|passwd|authorization)\s*[=:]\s*[^\s,;]+"
    r"|Bearer\s+[A-Za-z0-9._~+/=-]{8,}"
    r"|sk-[A-Za-z0-9_-]{8,}"
    r")"
)


def truncate_text(value: str, limit: int = MAX_DETAIL_CHARS) -> str:
    """Trim ``value`` to ``limit`` characters, keeping the head."""
    if len(value) <= limit:
        return value
    return f"{value[:limit]}... (truncated, {len(value)} chars total)"


def redact_text(value: str, limit: int = MAX_DETAIL_CHARS) -> str:
    """Redact common secret patterns and truncate ``value``."""
    return truncate_text(_SECRET_RE.sub(REDACTED, value), limit=limit)


def redact_value(
    value: Any, *, key: str | None = None, limit: int = MAX_DETAIL_CHARS
) -> Any:
    """Recursively redact sensitive keys and truncate long strings."""
    if key is not None and _SENSITIVE_KEY_RE.search(key):
        return REDACTED
    if isinstance(value, Mapping):
        return {
            str(k): redact_value(v, key=str(k), limit=limit) for k, v in value.items()
        }
    if isinstance(value, (list, tuple, set)):
        return [redact_value(item, limit=limit) for item in value]
    if isinstance(value, str):
        return redact_text(value, limit=limit)
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return redact_text(str(value), limit=limit)


def format_error(error: BaseException | str | None) -> str | None:
    """Normalize an error to a redacted, truncated string."""
    if error is None:
        return None
    if isinstance(error, BaseException):
        text = f"{type(error).__name__}: {error}"
    else:
        text = str(error)
    return redact_text(text)


def _normalize_details(details: Any) -> dict[str, Any]:
    if details is None:
        return {}
    if isinstance(details, Mapping):
        return redact_value(details)
    return {"value": redact_value(details)}


def build_log_fields(event: str, **fields: Any) -> dict[str, Any]:
    """Build the ``extra`` mapping for one structured log record."""
    extra: dict[str, Any] = {"event": event}
    for field in SCHEMA_FIELDS:
        if field in ("timestamp", "level", "event", "message"):
            continue
        if field not in fields:
            continue
        value = fields[field]
        if field == "details":
            value = _normalize_details(value)
        elif field == "error":
            value = format_error(value)
        extra[field] = value
    return extra


class StructuredFormatter(logging.Formatter):
    """Format a ``LogRecord`` as one JSON object with a stable schema."""

    def format_record(self, record: logging.LogRecord) -> dict[str, Any]:
        error = getattr(record, "error", None)
        if error is None and record.exc_info:
            error = record.exc_info[1] or record.exc_info[0]
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(
                timespec="milliseconds"
            ),
            "level": record.levelname,
            "event": getattr(record, "event", None) or record.name,
        }
        for field in SCHEMA_FIELDS:
            if field in ("timestamp", "level", "event", "message"):
                continue
            if field == "details":
                payload[field] = _normalize_details(getattr(record, field, None))
            elif field == "error":
                payload[field] = format_error(error)
            else:
                payload[field] = getattr(record, field, None)
        payload["message"] = redact_text(record.getMessage())
        return payload

    def format(self, record: logging.LogRecord) -> str:
        return json.dumps(self.format_record(record), ensure_ascii=False, default=str)


def log_event(
    logger: logging.Logger | logging.LoggerAdapter,
    level: int,
    event: str,
    *,
    message: str | None = None,
    **fields: Any,
) -> None:
    """Emit one structured log record through ``logger``."""
    logger.log(level, message or event, extra=build_log_fields(event, **fields))


def log_workflow_event(
    level: int,
    event: str,
    *,
    message: str | None = None,
    **fields: Any,
) -> None:
    """Emit a workflow log through ``workflow.logger``.

    ``workflow.logger`` is replay-aware and skips records during history
    replay. When called outside a workflow context (for example from a direct
    unit test of an update handler), fall back to a standard logger so the
    call never raises.
    """
    extra = build_log_fields(event, **fields)
    try:
        from temporalio import workflow

        workflow.logger.log(level, message or event, extra=extra)
    except Exception:  # noqa: BLE001 - fallback when outside a workflow context
        logging.getLogger("openviking_agent.temporal.workflow").log(
            level, message or event, extra=extra
        )


class JobJsonlHandler(logging.Handler):
    """Write structured records to ``<trace_dir>/temporal/<job_id>.jsonl``."""

    def __init__(
        self,
        directory: Path | str,
        *,
        formatter: logging.Formatter | None = None,
    ) -> None:
        super().__init__()
        self.directory = Path(directory)
        self.setFormatter(formatter or StructuredFormatter())

    def emit(self, record: logging.LogRecord) -> None:
        job_id = getattr(record, "job_id", None)
        if not job_id:
            return
        try:
            path = structured_trace_path(self.directory, str(job_id))
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8") as handle:
                handle.write(self.format(record) + "\n")
        except Exception:  # noqa: BLE001 - logging handlers must not raise
            self.handleError(record)


def _configure_temporal_loggers() -> None:
    """Keep Temporal's adapter messages clean; structured fields stay in extra."""
    from temporalio import activity, workflow

    workflow.logger.workflow_info_on_message = False
    activity.logger.activity_info_on_message = False


def remove_structured_handlers() -> None:
    """Remove and close handlers installed by :func:`configure_logging`."""
    root = logging.getLogger()
    for handler in list(root.handlers):
        if getattr(handler, "_openviking_structured", False):
            root.removeHandler(handler)
            handler.close()


def configure_logging(
    *,
    level: int = logging.INFO,
    stream: TextIO | None = None,
    trace_dir: Path | str | None = None,
    force: bool = False,
) -> None:
    """Configure JSON-line structured logging for the worker and starter."""
    root = logging.getLogger()
    if force:
        remove_structured_handlers()

    has_stream = any(
        getattr(handler, "_openviking_structured_stream", False)
        for handler in root.handlers
    )
    if not has_stream:
        stream_handler = logging.StreamHandler(stream or sys.stderr)
        stream_handler.setFormatter(StructuredFormatter())
        stream_handler.setLevel(level)
        stream_handler._openviking_structured = True  # type: ignore[attr-defined]
        stream_handler._openviking_structured_stream = True  # type: ignore[attr-defined]
        root.addHandler(stream_handler)

    has_file = any(
        getattr(handler, "_openviking_structured_file", False)
        for handler in root.handlers
    )
    if trace_dir is not None and not has_file:
        file_handler = JobJsonlHandler(trace_dir)
        file_handler.setLevel(level)
        file_handler._openviking_structured = True  # type: ignore[attr-defined]
        file_handler._openviking_structured_file = True  # type: ignore[attr-defined]
        root.addHandler(file_handler)

    root.setLevel(level)
    for name in (
        "temporalio.workflow",
        "temporalio.activity",
        "openviking_agent.temporal",
    ):
        logging.getLogger(name).setLevel(level)
    _configure_temporal_loggers()


__all__ = [
    "MAX_DETAIL_CHARS",
    "REDACTED",
    "SCHEMA_FIELDS",
    "JobJsonlHandler",
    "StructuredFormatter",
    "build_log_fields",
    "configure_logging",
    "format_error",
    "log_event",
    "log_workflow_event",
    "redact_text",
    "redact_value",
    "remove_structured_handlers",
    "truncate_text",
]
