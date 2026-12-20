"""Temporal Activities for the agent-job workflow.

The Workflow only orchestrates; every LLM call, tool call and storage write
happens here. Heavy imports (LangChain, OpenViking, the agent) are done lazily
inside the Activity functions so importing this module from the Workflow
sandbox stays cheap.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from typing import Any

from temporalio import activity
from temporalio.exceptions import ApplicationError

from .logging import log_event
from .models import (
    ACTION_CALL_TOOL,
    ACTION_COMPLETE,
    ACTION_REQUEST_APPROVAL,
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
from .storage import get_publication_store, get_report_store

PREVIEW_CHARS = 500


def _activity_info_or_none():
    try:
        return activity.info()
    except RuntimeError:
        return None


def _log_activity(
    activity_name: str,
    level: int,
    event: str,
    *,
    message: str | None = None,
    **fields: Any,
) -> None:
    info = _activity_info_or_none()
    log_event(
        activity.logger,
        level,
        event,
        message=message,
        workflow_id=info.workflow_id if info else None,
        workflow_run_id=info.workflow_run_id if info else None,
        workflow_type=info.workflow_type if info else None,
        activity_name=info.activity_type if info else activity_name,
        activity_id=info.activity_id if info else None,
        attempt=info.attempt if info else None,
        **fields,
    )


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


def _extract_llm_usage(message: Any) -> dict[str, Any]:
    """Extract token usage from a LangChain AI message when available.

    Keys are deliberately named ``input``/``output``/``total`` rather than
    ``*_tokens`` because the structured-log redactor treats any key containing
    ``token`` as sensitive.
    """
    usage = getattr(message, "usage_metadata", None)
    response_metadata = getattr(message, "response_metadata", None) or {}
    model_name = None
    if isinstance(response_metadata, Mapping):
        model_name = response_metadata.get("model_name") or response_metadata.get(
            "model"
        )

    def _value(source: Any, key: str) -> int | None:
        if isinstance(source, Mapping):
            raw = source.get(key)
        else:
            raw = getattr(source, key, None)
        if isinstance(raw, bool):
            return None
        if isinstance(raw, (int, float)):
            return int(raw)
        return None

    input_tokens = _value(usage, "input_tokens")
    output_tokens = _value(usage, "output_tokens")
    total_tokens = _value(usage, "total_tokens")

    if input_tokens is None and output_tokens is None and total_tokens is None:
        token_usage = (
            response_metadata.get("token_usage")
            if isinstance(response_metadata, Mapping)
            else None
        )
        input_tokens = _value(token_usage, "prompt_tokens")
        output_tokens = _value(token_usage, "completion_tokens")
        total_tokens = _value(token_usage, "total_tokens")

    available = any(
        value is not None for value in (input_tokens, output_tokens, total_tokens)
    )
    if not available:
        return {
            "available": False,
            "reason": "usage_metadata_missing",
            "model": model_name,
        }
    if total_tokens is None and input_tokens is not None and output_tokens is not None:
        total_tokens = input_tokens + output_tokens
    return {
        "available": True,
        "input": input_tokens,
        "output": output_tokens,
        "total": total_tokens,
        "model": model_name,
    }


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


@activity.defn
async def decide_next_action(input: DecideInput) -> DecisionResult:
    """Run one LangGraph decision turn and return a structured decision."""
    _log_activity(
        "decide_next_action",
        logging.INFO,
        "activity_started",
        job_id=input.job_id,
        tenant_id=input.tenant_id,
        step_number=input.step_number,
        outcome="started",
        details={
            "max_steps": input.max_steps,
            "require_approval": input.require_approval,
            "approval_granted": input.approval_granted,
            "message_count": len(input.messages),
        },
    )
    try:
        if input.approval_granted and input.pending_draft is not None:
            result = DecisionResult(
                decision=Decision(action=ACTION_COMPLETE, report=input.pending_draft),
                ai_message=None,
            )
            _log_activity(
                "decide_next_action",
                logging.INFO,
                "activity_succeeded",
                job_id=input.job_id,
                tenant_id=input.tenant_id,
                step_number=input.step_number,
                outcome="succeeded",
                decision=ACTION_COMPLETE,
                details={
                    "short_circuit": True,
                    "llm_usage": {
                        "available": False,
                        "reason": "short_circuit",
                    },
                },
            )
            return result

        from ..agent import make_model, next_ai_message
        from ..viking_tools import ALL_TOOLS
        from .decision_tools import request_approval

        try:
            model = make_model()
        except RuntimeError as exc:
            raise ApplicationError(
                str(exc), type="ConfigurationError", non_retryable=True
            ) from exc

        messages = _to_langchain_messages(input.messages)
        tools = [*ALL_TOOLS, request_approval]
        force_finalize = input.step_number >= input.max_steps - 1
        try:
            ai_message = await asyncio.to_thread(
                next_ai_message,
                messages,
                model,
                tools,
                force_finalize=force_finalize,
            )
        except Exception as exc:
            raise ApplicationError(f"LLM call failed: {exc}", type="LLMError") from exc

        decision = ai_message_to_decision(
            ai_message,
            job_id=input.job_id,
            step_number=input.step_number,
            require_approval=input.require_approval,
            approval_granted=input.approval_granted,
        )
        result = DecisionResult(
            decision=decision,
            ai_message=_normalize_ai_message(ai_message, decision),
        )
        _log_activity(
            "decide_next_action",
            logging.INFO,
            "activity_succeeded",
            job_id=input.job_id,
            tenant_id=input.tenant_id,
            step_number=input.step_number,
            outcome="succeeded",
            decision=decision.action,
            details={
                "tool_name": decision.tool_name,
                "has_report": decision.report is not None,
                "report_length": len(decision.report or ""),
                "llm_usage": _extract_llm_usage(ai_message),
            },
        )
        return result
    except ApplicationError as exc:
        _log_activity(
            "decide_next_action",
            logging.ERROR,
            "activity_failed",
            job_id=input.job_id,
            tenant_id=input.tenant_id,
            step_number=input.step_number,
            outcome="failed",
            error=exc,
            details={"error_type": getattr(exc, "type", type(exc).__name__)},
        )
        raise
    except Exception as exc:
        _log_activity(
            "decide_next_action",
            logging.ERROR,
            "activity_failed",
            job_id=input.job_id,
            tenant_id=input.tenant_id,
            step_number=input.step_number,
            outcome="failed",
            error=exc,
            details={"error_type": type(exc).__name__},
        )
        raise


@activity.defn
async def execute_tool(input: ToolInput) -> ToolResult:
    """Execute one tool through the scoped retrieval layer."""
    _log_activity(
        "execute_tool",
        logging.INFO,
        "activity_started",
        job_id=input.job_id,
        tenant_id=input.tenant_id,
        step_number=input.step_number,
        tool_name=input.tool_name,
        outcome="started",
        details={
            "arguments": dict(input.arguments),
            "document_count": len(input.document_ids),
        },
    )
    try:
        from .retrieval import AccessScope, ToolNotFoundError, run_tool

        scope = AccessScope.from_input(input.tenant_id, input.document_ids)
        try:
            content = await asyncio.to_thread(
                run_tool, input.tool_name, input.arguments, scope
            )
        except ToolNotFoundError as exc:
            raise ApplicationError(
                str(exc), type="InvalidInput", non_retryable=True
            ) from exc
        except FileNotFoundError as exc:
            raise ApplicationError(
                f"Retrieval corpus not found: {exc}",
                type="ConfigurationError",
                non_retryable=True,
            ) from exc
        except (TypeError, ValueError) as exc:
            raise ApplicationError(
                f"Invalid arguments for {input.tool_name}: {exc}",
                type="InvalidInput",
                non_retryable=True,
            ) from exc
        result = ToolResult(tool_name=input.tool_name, content=content)
        _log_activity(
            "execute_tool",
            logging.INFO,
            "activity_succeeded",
            job_id=input.job_id,
            tenant_id=input.tenant_id,
            step_number=input.step_number,
            tool_name=input.tool_name,
            outcome="succeeded",
            details={
                "result_preview": content[:PREVIEW_CHARS],
                "result_length": len(content),
            },
        )
        return result
    except ApplicationError as exc:
        _log_activity(
            "execute_tool",
            logging.ERROR,
            "activity_failed",
            job_id=input.job_id,
            tenant_id=input.tenant_id,
            step_number=input.step_number,
            tool_name=input.tool_name,
            outcome="failed",
            error=exc,
            details={"error_type": getattr(exc, "type", type(exc).__name__)},
        )
        raise
    except Exception as exc:
        _log_activity(
            "execute_tool",
            logging.ERROR,
            "activity_failed",
            job_id=input.job_id,
            tenant_id=input.tenant_id,
            step_number=input.step_number,
            tool_name=input.tool_name,
            outcome="failed",
            error=exc,
            details={"error_type": type(exc).__name__},
        )
        raise


@activity.defn
async def save_draft(input: DraftInput) -> DraftRef:
    """Persist an approval draft through the configured report store."""
    _log_activity(
        "save_draft",
        logging.INFO,
        "activity_started",
        job_id=input.job_id,
        tenant_id=input.tenant_id,
        outcome="started",
        details={"draft_id": input.draft_id, "content_length": len(input.content)},
    )
    try:
        store = get_report_store()
        draft_ref = await asyncio.to_thread(
            store.save_draft,
            input.job_id,
            input.tenant_id,
            input.draft_id,
            input.content,
        )
    except Exception as exc:
        _log_activity(
            "save_draft",
            logging.ERROR,
            "activity_failed",
            job_id=input.job_id,
            tenant_id=input.tenant_id,
            outcome="failed",
            error=exc,
            details={"draft_id": input.draft_id},
        )
        raise
    _log_activity(
        "save_draft",
        logging.INFO,
        "activity_succeeded",
        job_id=input.job_id,
        tenant_id=input.tenant_id,
        outcome="succeeded",
        details={"draft_id": draft_ref.draft_id, "uri": draft_ref.uri},
    )
    return draft_ref


@activity.defn
async def save_final_report(input: ReportInput) -> ReportRef:
    """Persist the final report through the configured report store."""
    _log_activity(
        "save_final_report",
        logging.INFO,
        "activity_started",
        job_id=input.job_id,
        tenant_id=input.tenant_id,
        step_number=input.step_number,
        outcome="started",
        details={"report_length": len(input.report)},
    )
    try:
        store = get_report_store()
        report_ref = await asyncio.to_thread(
            store.save_final_report, input.job_id, input.tenant_id, input.report
        )
    except Exception as exc:
        _log_activity(
            "save_final_report",
            logging.ERROR,
            "activity_failed",
            job_id=input.job_id,
            tenant_id=input.tenant_id,
            step_number=input.step_number,
            outcome="failed",
            error=exc,
        )
        raise
    _log_activity(
        "save_final_report",
        logging.INFO,
        "activity_succeeded",
        job_id=input.job_id,
        tenant_id=input.tenant_id,
        step_number=input.step_number,
        outcome="succeeded",
        details={"report_uri": report_ref.uri},
    )
    return report_ref


@activity.defn
async def publish_report(input: PublishInput) -> PublishResult:
    """Publish the report idempotently through the configured publication store."""
    _log_activity(
        "publish_report",
        logging.INFO,
        "activity_started",
        job_id=input.job_id,
        tenant_id=input.tenant_id,
        outcome="started",
        details={
            "idempotency_key": input.idempotency_key,
            "report_uri": input.report_uri,
        },
    )
    try:
        store = get_publication_store()
        result = await asyncio.to_thread(
            store.publish,
            input.job_id,
            input.tenant_id,
            input.report_uri,
            input.idempotency_key,
        )
    except Exception as exc:
        _log_activity(
            "publish_report",
            logging.ERROR,
            "activity_failed",
            job_id=input.job_id,
            tenant_id=input.tenant_id,
            outcome="failed",
            error=exc,
            details={"idempotency_key": input.idempotency_key},
        )
        raise
    _log_activity(
        "publish_report",
        logging.INFO,
        "activity_succeeded",
        job_id=input.job_id,
        tenant_id=input.tenant_id,
        publication_id=result.publication_id,
        duplicate=result.duplicate,
        outcome="duplicate" if result.duplicate else "succeeded",
        details={
            "idempotency_key": result.idempotency_key,
            "uri": result.uri,
        },
    )
    return result


__all__ = [
    "ai_message_to_decision",
    "decide_next_action",
    "execute_tool",
    "publish_report",
    "save_draft",
    "save_final_report",
]
