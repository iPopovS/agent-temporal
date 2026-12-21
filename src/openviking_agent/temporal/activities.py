"""Temporal Activities for the agent-job workflow.

The Workflow only orchestrates; every LLM call, tool call and storage write
happens here. Heavy imports (LangChain, OpenViking, the agent) are done lazily
inside the Activity functions so importing this module from the Workflow
sandbox stays cheap.

Every Activity classifies its failures into an ``ApplicationError`` type so the
Workflow's retry policies, terminal error and structured logs distinguish
permanent failures (never retried) from transient ones (bounded retries), and
logs one structured JSON event per attempt through :mod:`.observability`.
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
from typing import Any, NoReturn

from temporalio import activity
from temporalio.exceptions import ApplicationError

from .models import (
    ACTION_CALL_TOOL,
    ACTION_COMPLETE,
    ACTION_REQUEST_APPROVAL,
    ACTIVITY_ERROR_CONFIGURATION,
    ACTIVITY_ERROR_INVALID_INPUT,
    ACTIVITY_ERROR_LLM,
    ACTIVITY_ERROR_PERMISSION_DENIED,
    ACTIVITY_ERROR_STORAGE,
    ACTIVITY_ERROR_TOOL,
    DecideInput,
    Decision,
    DecisionResult,
    DraftInput,
    DraftRef,
    MessageRecord,
    PublishInput,
    PublishResult,
    ReportInput,
    ReportRef,
    ToolInput,
    ToolResult,
)
from .observability import bounded, log_activity, redact
from .storage import get_publication_store, get_report_store

# HTTP statuses that are worth retrying even though they are 4xx.
_TRANSIENT_HTTP_STATUSES = frozenset({408, 409, 429})


def _flatten_content(content: Any) -> str:
    """Flatten message content (a string or content blocks) to plain text."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for block in content:
            if isinstance(block, str):
                parts.append(block)
            elif isinstance(block, dict) and isinstance(block.get("text"), str):
                parts.append(block["text"])
        return "\n".join(parts)
    return "" if content is None else str(content)


def _to_langchain_messages(records: list[MessageRecord]) -> list[Any]:
    from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

    messages: list[Any] = []
    for record in records:
        if record.role == "human":
            messages.append(HumanMessage(content=record.content))
        elif record.role == "ai":
            tool_calls = [
                {
                    "name": call["name"],
                    "args": call.get("args", {}),
                    "id": call.get("id") or f"call_{index}",
                    "type": "tool_call",
                }
                for index, call in enumerate(record.tool_calls)
            ]
            messages.append(AIMessage(content=record.content, tool_calls=tool_calls))
        elif record.role == "tool":
            messages.append(
                ToolMessage(
                    content=record.content,
                    tool_call_id=record.tool_call_id or "",
                    name=record.name,
                )
            )
        else:
            raise ValueError(f"Unsupported message role: {record.role!r}")
    return messages


def _to_message_record(message: Any) -> MessageRecord:
    tool_calls = [
        {
            "name": call["name"],
            "args": call.get("args", {}),
            "id": call.get("id") or f"call_{index}",
        }
        for index, call in enumerate(getattr(message, "tool_calls", []) or [])
    ]
    return MessageRecord(
        role="ai",
        content=_flatten_content(message.content),
        tool_calls=tool_calls,
    )


def ai_message_to_decision(
    message: Any,
    *,
    job_id: str,
    step_number: int,
    require_approval: bool,
    approval_granted: bool,
) -> Decision:
    """Map one model turn onto the structured decision the Workflow inspects."""
    tool_calls = list(getattr(message, "tool_calls", []) or [])
    if tool_calls:
        first = tool_calls[0]
        name = first["name"]
        args = dict(first.get("args") or {})
        call_id = first.get("id") or "call_0"
        if name == "request_approval":
            return Decision(
                action=ACTION_REQUEST_APPROVAL,
                tool_call_id=call_id,
                draft_id=f"{job_id}:draft:{step_number}",
                report=str(args.get("draft", "")),
            )
        return Decision(
            action=ACTION_CALL_TOOL,
            tool_name=name,
            arguments=args,
            tool_call_id=call_id,
        )

    text = _flatten_content(message.content).strip()
    if require_approval and not approval_granted:
        return Decision(
            action=ACTION_REQUEST_APPROVAL,
            draft_id=f"{job_id}:draft:{step_number}",
            report=text,
        )
    return Decision(action=ACTION_COMPLETE, report=text)


def _normalize_ai_message(message: Any, decision: Decision) -> MessageRecord:
    """Keep only the tool call the Workflow will actually execute."""
    record = _to_message_record(message)
    if decision.action == ACTION_CALL_TOOL and record.tool_calls:
        record.tool_calls = record.tool_calls[:1]
    return record


def _extract_usage(message: Any) -> dict[str, int] | None:
    """Return only the token counts the provider reported.

    Providers that omit usage metadata yield ``None``; usage is never
    estimated or invented.
    """
    metadata = getattr(message, "usage_metadata", None)
    if not isinstance(metadata, dict):
        return None
    usage = {
        key: metadata[key]
        for key in ("input_tokens", "output_tokens", "total_tokens")
        if isinstance(metadata.get(key), int)
    }
    return usage or None


def _http_status(exc: Exception) -> int | None:
    status = getattr(exc, "status_code", None)
    return status if isinstance(status, int) else None


def classify_llm_error(exc: Exception) -> tuple[str, bool]:
    """Return ``(error_type, retryable)`` for a model-call failure.

    Permanent provider rejections (missing/invalid credentials, unknown model,
    malformed request) fail without retries as ``ConfigurationError``.
    Network/timeout errors, 408/409/429, 5xx and unrecognised failures remain
    retryable ``LLMError`` so a temporary provider problem is not turned into
    a permanent failure.
    """
    status = _http_status(exc)
    if status is None:
        return ACTIVITY_ERROR_LLM, True
    if status in _TRANSIENT_HTTP_STATUSES or status >= 500:
        return ACTIVITY_ERROR_LLM, True
    return ACTIVITY_ERROR_CONFIGURATION, False


def classify_tool_error(exc: Exception) -> tuple[str, bool]:
    """Return ``(error_type, retryable)`` for a tool-execution failure."""
    if isinstance(exc, NotImplementedError):
        return ACTIVITY_ERROR_INVALID_INPUT, False
    if isinstance(exc, (TypeError, ValueError)):
        return ACTIVITY_ERROR_INVALID_INPUT, False
    if isinstance(exc, PermissionError):
        return ACTIVITY_ERROR_PERMISSION_DENIED, False
    if isinstance(exc, FileNotFoundError):
        return ACTIVITY_ERROR_CONFIGURATION, False
    return ACTIVITY_ERROR_TOOL, True


def classify_storage_error(exc: Exception) -> tuple[str, bool]:
    """Return ``(error_type, retryable)`` for a storage/publication failure."""
    if isinstance(exc, sqlite3.OperationalError):
        text = str(exc).lower()
        if "locked" in text or "busy" in text:
            return ACTIVITY_ERROR_STORAGE, True
        return ACTIVITY_ERROR_CONFIGURATION, False
    if isinstance(exc, sqlite3.IntegrityError):
        # A competing row resolves through the idempotent duplicate branch on
        # the next attempt instead of creating a second logical publication.
        return ACTIVITY_ERROR_STORAGE, True
    if isinstance(exc, sqlite3.DatabaseError):
        return ACTIVITY_ERROR_CONFIGURATION, False
    if isinstance(exc, PermissionError):
        return ACTIVITY_ERROR_PERMISSION_DENIED, False
    if isinstance(exc, FileNotFoundError):
        return ACTIVITY_ERROR_CONFIGURATION, False
    if isinstance(exc, (TypeError, ValueError)):
        return ACTIVITY_ERROR_INVALID_INPUT, False
    return ACTIVITY_ERROR_STORAGE, True


def _fail(
    exc: Exception,
    *,
    error_type: str,
    retryable: bool,
    operation: str,
    event: str,
    activity_name: str,
    job_id: str,
    tenant_id: str,
    step_number: int,
    **fields: Any,
) -> NoReturn:
    """Log one classified failure and raise the matching ApplicationError."""
    detail = bounded(redact(f"{type(exc).__name__}: {exc}"))
    log_activity(
        event,
        job_id=job_id,
        tenant_id=tenant_id,
        step_number=step_number,
        activity_name=activity_name,
        level=logging.ERROR,
        error_type=error_type,
        retryable=retryable,
        error=detail,
        **fields,
    )
    raise ApplicationError(
        f"{operation} failed ({error_type}): {detail}",
        type=error_type,
        non_retryable=not retryable,
    ) from exc


@activity.defn
async def decide_next_action(input: DecideInput) -> DecisionResult:
    """Run one LangGraph decision turn and return a structured decision."""
    log_fields = {
        "job_id": input.job_id,
        "tenant_id": input.tenant_id,
        "step_number": input.step_number,
    }
    force_finalize = input.step_number >= input.max_steps - 1
    log_activity(
        "decision_started",
        activity_name="decide_next_action",
        message_count=len(input.messages),
        max_steps=input.max_steps,
        force_finalize=force_finalize,
        approval_granted=input.approval_granted,
        has_pending_draft=input.pending_draft is not None,
        **log_fields,
    )
    if input.approval_granted and input.pending_draft is not None:
        log_activity(
            "decision_completed",
            activity_name="decide_next_action",
            action=ACTION_COMPLETE,
            llm_called=False,
            **log_fields,
        )
        return DecisionResult(
            decision=Decision(action=ACTION_COMPLETE, report=input.pending_draft),
            ai_message=None,
        )

    from ..agent import make_model, next_ai_message
    from ..viking_tools import ALL_TOOLS
    from .decision_tools import request_approval

    try:
        model = make_model()
    except Exception as exc:  # noqa: BLE001 - missing/invalid model configuration
        _fail(
            exc,
            error_type=ACTIVITY_ERROR_CONFIGURATION,
            retryable=False,
            operation="Model configuration",
            event="decision_failed",
            activity_name="decide_next_action",
            **log_fields,
        )

    try:
        messages = _to_langchain_messages(input.messages)
    except ValueError as exc:
        _fail(
            exc,
            error_type=ACTIVITY_ERROR_INVALID_INPUT,
            retryable=False,
            operation="Conversation conversion",
            event="decision_failed",
            activity_name="decide_next_action",
            **log_fields,
        )

    tools = [*ALL_TOOLS, request_approval]
    try:
        ai_message = await asyncio.to_thread(
            next_ai_message,
            messages,
            model,
            tools,
            force_finalize=force_finalize,
        )
    except Exception as exc:  # noqa: BLE001 - every provider failure is classified
        error_type, retryable = classify_llm_error(exc)
        _fail(
            exc,
            error_type=error_type,
            retryable=retryable,
            operation="LLM call",
            event="decision_failed",
            activity_name="decide_next_action",
            **log_fields,
        )

    decision = ai_message_to_decision(
        ai_message,
        job_id=input.job_id,
        step_number=input.step_number,
        require_approval=input.require_approval,
        approval_granted=input.approval_granted,
    )
    usage = _extract_usage(ai_message)
    log_activity(
        "decision_completed",
        activity_name="decide_next_action",
        action=decision.action,
        tool_name=decision.tool_name,
        llm_called=True,
        usage=usage,
        **log_fields,
    )
    return DecisionResult(
        decision=decision,
        ai_message=_normalize_ai_message(ai_message, decision),
        usage=usage,
    )


@activity.defn
async def execute_tool(input: ToolInput) -> ToolResult:
    """Execute one tool through the scoped retrieval layer."""
    from .retrieval import AccessScope, ToolNotFoundError, run_tool

    log_fields = {
        "job_id": input.job_id,
        "tenant_id": input.tenant_id,
        "step_number": input.step_number,
    }
    log_activity(
        "tool_started",
        activity_name="execute_tool",
        tool_name=input.tool_name,
        argument_names=sorted(input.arguments),
        document_id_count=len(input.document_ids),
        **log_fields,
    )
    failed_fields = {"tool_name": input.tool_name, **log_fields}
    scope = AccessScope.from_input(input.tenant_id, input.document_ids)
    try:
        content = await asyncio.to_thread(
            run_tool, input.tool_name, input.arguments, scope
        )
    except ToolNotFoundError as exc:
        # Unknown tool: a permanent error, never retried as a transient one.
        _fail(
            exc,
            error_type=ACTIVITY_ERROR_INVALID_INPUT,
            retryable=False,
            operation=f"Tool {input.tool_name}",
            event="tool_failed",
            activity_name="execute_tool",
            **failed_fields,
        )
    except Exception as exc:  # noqa: BLE001 - every tool failure is classified
        error_type, retryable = classify_tool_error(exc)
        _fail(
            exc,
            error_type=error_type,
            retryable=retryable,
            operation=f"Tool {input.tool_name}",
            event="tool_failed",
            activity_name="execute_tool",
            **failed_fields,
        )
    log_activity(
        "tool_completed",
        activity_name="execute_tool",
        tool_name=input.tool_name,
        result_chars=len(content),
        **log_fields,
    )
    return ToolResult(tool_name=input.tool_name, content=content)


@activity.defn
async def save_draft(input: DraftInput) -> DraftRef:
    """Persist an approval draft through the configured report store."""
    log_fields = {
        "job_id": input.job_id,
        "tenant_id": input.tenant_id,
        "step_number": input.step_number,
    }
    log_activity(
        "storage_started",
        activity_name="save_draft",
        draft_id=input.draft_id,
        content_chars=len(input.content),
        **log_fields,
    )
    store = get_report_store()
    try:
        draft_ref = await asyncio.to_thread(
            store.save_draft,
            input.job_id,
            input.tenant_id,
            input.draft_id,
            input.content,
        )
    except Exception as exc:  # noqa: BLE001 - every storage failure is classified
        error_type, retryable = classify_storage_error(exc)
        _fail(
            exc,
            error_type=error_type,
            retryable=retryable,
            operation="Save draft",
            event="storage_failed",
            activity_name="save_draft",
            **log_fields,
        )
    log_activity(
        "storage_completed",
        activity_name="save_draft",
        draft_id=draft_ref.draft_id,
        content_chars=len(input.content),
        **log_fields,
    )
    return draft_ref


@activity.defn
async def save_final_report(input: ReportInput) -> ReportRef:
    """Persist the final report through the configured report store."""
    log_fields = {
        "job_id": input.job_id,
        "tenant_id": input.tenant_id,
        "step_number": input.step_number,
    }
    log_activity(
        "storage_started",
        activity_name="save_final_report",
        content_chars=len(input.report),
        **log_fields,
    )
    store = get_report_store()
    try:
        report_ref = await asyncio.to_thread(
            store.save_final_report, input.job_id, input.tenant_id, input.report
        )
    except Exception as exc:  # noqa: BLE001 - every storage failure is classified
        error_type, retryable = classify_storage_error(exc)
        _fail(
            exc,
            error_type=error_type,
            retryable=retryable,
            operation="Save final report",
            event="storage_failed",
            activity_name="save_final_report",
            **log_fields,
        )
    log_activity(
        "storage_completed",
        activity_name="save_final_report",
        content_chars=len(input.report),
        **log_fields,
    )
    return report_ref


@activity.defn
async def publish_report(input: PublishInput) -> PublishResult:
    """Publish the report idempotently through the configured publication store."""
    log_fields = {
        "job_id": input.job_id,
        "tenant_id": input.tenant_id,
        "step_number": input.step_number,
    }
    log_activity(
        "publish_started",
        activity_name="publish_report",
        idempotency_key=input.idempotency_key,
        **log_fields,
    )
    store = get_publication_store()
    try:
        publication = await asyncio.to_thread(
            store.publish,
            input.job_id,
            input.tenant_id,
            input.report_uri,
            input.idempotency_key,
        )
    except Exception as exc:  # noqa: BLE001 - every publish failure is classified
        error_type, retryable = classify_storage_error(exc)
        _fail(
            exc,
            error_type=error_type,
            retryable=retryable,
            operation="Publish report",
            event="publish_failed",
            activity_name="publish_report",
            idempotency_key=input.idempotency_key,
            **log_fields,
        )
    log_activity(
        "publish_completed",
        activity_name="publish_report",
        idempotency_key=publication.idempotency_key,
        publication_id=publication.publication_id,
        duplicate=publication.duplicate,
        **log_fields,
    )
    return publication


# Every Activity the Worker registers; each one has an explicit ActivityPolicy
# in ``workflows.ACTIVITY_POLICIES``.
ALL_ACTIVITIES = (
    decide_next_action,
    execute_tool,
    save_draft,
    save_final_report,
    publish_report,
)


__all__ = [
    "ALL_ACTIVITIES",
    "ai_message_to_decision",
    "classify_llm_error",
    "classify_storage_error",
    "classify_tool_error",
    "decide_next_action",
    "execute_tool",
    "publish_report",
    "save_draft",
    "save_final_report",
]
