"""Structured, correlated logging for the Temporal agent job.

Activities log through ``activity.logger`` and Workflow code logs through
``workflow.logger``. Both are Temporal's context-aware adapters; the Workflow
adapter also suppresses logs while replaying history, so a replayed Workflow
does not duplicate log lines.

Every record is one JSON object in the log message, so lines can be matched on
``job_id``, ``tenant_id``, ``step_number``, ``activity`` and ``attempt``
without a custom formatter.

Only metadata is logged: never prompts, document bodies, drafts/reports,
tool arguments or credential values. Secret-looking environment values are
redacted from any message that is logged.
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any

from temporalio import activity, workflow

# The JSON payload below already carries the Temporal context (activity name,
# attempt, activity_id, workflow_id, run id), so do not let the SDK adapters
# append their own "(activity_id=...)" / "(workflow_id=...)" suffix; the log
# message stays a single parseable JSON object. The Temporal details are still
# added to the record's ``extra`` as usual.
activity.logger.activity_info_on_message = False
workflow.logger.workflow_info_on_message = False

_SECRET_ENV_HINTS = ("KEY", "TOKEN", "SECRET", "PASSWORD")
_MIN_SECRET_LENGTH = 4
_REDACTED = "[REDACTED]"
ERROR_MESSAGE_CHARS = 300


def redact(text: str) -> str:
    """Replace any configured secret value that occurs in ``text``."""
    redacted = text
    for name, value in os.environ.items():
        if len(value) < _MIN_SECRET_LENGTH:
            continue
        if any(hint in name.upper() for hint in _SECRET_ENV_HINTS):
            redacted = redacted.replace(value, _REDACTED)
    return redacted


def bounded(text: str, limit: int = ERROR_MESSAGE_CHARS) -> str:
    """Collapse whitespace and truncate ``text`` to ``limit`` characters."""
    collapsed = " ".join(str(text).split())
    if len(collapsed) <= limit:
        return collapsed
    return collapsed[: limit - 1] + "…"


def _dumps(payload: dict[str, Any]) -> str:
    return json.dumps(payload, sort_keys=True, default=str, ensure_ascii=False)


def log_activity(
    event: str,
    *,
    job_id: str,
    tenant_id: str,
    step_number: int,
    activity_name: str | None = None,
    level: int = logging.INFO,
    **fields: Any,
) -> None:
    """Log one structured Activity event correlated with the job and step.

    A no-op outside an Activity (for example a direct unit-test call), so
    logging never changes control flow.
    """
    if not activity.in_activity():
        return
    info = activity.info()
    payload: dict[str, Any] = {
        "event": event,
        "component": "activity",
        "job_id": job_id,
        "tenant_id": tenant_id,
        "step_number": step_number,
        "activity": activity_name or info.activity_type,
        "attempt": info.attempt,
        "activity_id": info.activity_id,
        "workflow_id": info.workflow_id,
        "workflow_run_id": info.workflow_run_id,
    }
    payload.update(fields)
    activity.logger.log(level, _dumps(payload))


def log_workflow(
    event: str,
    *,
    job_id: str,
    tenant_id: str,
    step_number: int,
    level: int = logging.INFO,
    **fields: Any,
) -> None:
    """Log one structured Workflow event correlated with the job and step.

    A no-op outside a Workflow event loop (for example a direct unit-test call
    of a handler), so logging never changes control flow.
    """
    if not workflow.in_workflow():
        return
    info = workflow.info()
    payload: dict[str, Any] = {
        "event": event,
        "component": "workflow",
        "job_id": job_id,
        "tenant_id": tenant_id,
        "step_number": step_number,
        "workflow_id": info.workflow_id,
        "workflow_run_id": info.run_id,
        "workflow_type": info.workflow_type,
        "task_queue": info.task_queue,
    }
    payload.update(fields)
    workflow.logger.log(level, _dumps(payload))


def log_scheduler(
    event: str,
    *,
    job_id: str | None = None,
    tenant_id: str | None = None,
    step_number: int | None = None,
    level: int = logging.INFO,
    **fields: Any,
) -> None:
    """Log one structured scheduler event correlated with the scheduler run.

    Scheduler events carry the scheduler Workflow context plus the permit/job
    fields supplied by the caller (``permit_id``, ``priority``, ``policy``,
    ``queue_length``, ``active_total``, ``active_by_user``, ``reason``,
    ``admission_state``, ``queue_position``, ``wait_seconds``).
    """
    if not workflow.in_workflow():
        return
    info = workflow.info()
    payload: dict[str, Any] = {
        "event": event,
        "component": "scheduler",
        "workflow_id": info.workflow_id,
        "workflow_run_id": info.run_id,
        "workflow_type": info.workflow_type,
        "task_queue": info.task_queue,
        "job_id": job_id,
        "tenant_id": tenant_id,
        "step_number": step_number,
    }
    payload.update(fields)
    workflow.logger.log(level, _dumps(payload))


def configure_logging(level: str | int | None = None) -> None:
    """Enable the structured INFO logs in the Worker process.

    The ``temporalio.workflow`` and ``temporalio.activity`` loggers inherit the
    root level (WARNING by default), which would drop the INFO events emitted
    above. Call this once from the Worker entry point.
    """
    resolved: str | int = level if level is not None else os.getenv(
        "LOG_LEVEL", "INFO"
    )
    if isinstance(resolved, str):
        resolved = resolved.upper()
    logging.basicConfig(level=resolved)
    for name in (
        "temporalio.activity",
        "temporalio.workflow",
        "openviking_agent",
    ):
        logging.getLogger(name).setLevel(resolved)


__all__ = [
    "ERROR_MESSAGE_CHARS",
    "bounded",
    "configure_logging",
    "log_activity",
    "log_scheduler",
    "log_workflow",
    "redact",
]
