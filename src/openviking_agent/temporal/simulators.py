"""Deterministic simulator Activities for recovery experiments.

The simulator is configured by a JSON file pointed to by ``SIM_CONFIG`` and
writes one JSON line per Activity attempt to ``SIM_LOG``. It never calls a real
LLM or OpenViking; only ``publish_report`` touches the real local
``SqlitePublicationStore`` so publication idempotency is exercised for real.

Config shape (all sections optional)::

    {
      "decisions": [
        {"step": 0, "action": "CALL_TOOL", "tool_name": "keyword_search",
         "arguments": {"query": "ozempic"}, "tool_call_id": "call-1"},
        {"step": 1, "action": "COMPLETE", "report": "The answer."}
      ],
      "tool_results": [
        {"step": 0, "tool_name": "keyword_search", "content": "result"}
      ],
      "delays": [
        {"activity": "execute_tool", "step": 0, "attempt": 1, "seconds": 30}
      ],
      "gates": [
        {"activity": "decide_next_action", "step": 1, "attempt": 1,
         "timeout_seconds": 30}
      ],
      "errors": [
        {"activity": "execute_tool", "step": 0, "attempts": [1, 2, 3],
         "kind": "transient", "type": "TransientError", "message": "boom"}
      ],
      "publish": {
        "lost_ack": "error",
        "lost_ack_attempts": [1],
        "block_seconds": 30
      }
    }
"""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from temporalio import activity
from temporalio.exceptions import ApplicationError

from .models import (
    ACTION_CALL_TOOL,
    ACTION_COMPLETE,
    ACTION_REQUEST_APPROVAL,
    DecideInput,
    Decision,
    DecisionResult,
    MessageRecord,
    PublishInput,
    PublishResult,
    ToolInput,
    ToolResult,
)
from .storage import SqlitePublicationStore, get_publication_store

_LOG_LOCK = threading.Lock()


def load_sim_config() -> dict[str, Any]:
    """Load the simulator config from ``SIM_CONFIG`` (empty if unset)."""
    path = os.getenv("SIM_CONFIG")
    if not path:
        return {}
    try:
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, json.JSONDecodeError):
        return {}
    return data if isinstance(data, dict) else {}


def _current_attempt() -> int:
    try:
        return int(activity.info().attempt)
    except Exception:  # noqa: BLE001 - outside an Activity context
        return 1


def _activity_context() -> dict[str, Any]:
    try:
        info = activity.info()
    except Exception:  # noqa: BLE001 - outside an Activity context
        return {}
    return {
        "activity_id": info.activity_id,
        "workflow_id": info.workflow_id,
        "workflow_run_id": info.workflow_run_id,
    }


def _log_attempt(
    activity_name: str,
    *,
    attempt: int,
    step: int | None,
    job_id: str | None,
    outcome: str,
    **extra: Any,
) -> None:
    """Append one per-attempt JSONL record to ``SIM_LOG``."""
    path = os.getenv("SIM_LOG")
    if not path:
        return
    record: dict[str, Any] = {
        "timestamp": datetime.now(UTC).isoformat(timespec="milliseconds"),
        "monotonic": time.monotonic(),
        "activity": activity_name,
        "attempt": attempt,
        "step": step,
        "job_id": job_id,
        "outcome": outcome,
        "pid": os.getpid(),
    }
    record.update(_activity_context())
    record.update(extra)
    try:
        log_path = Path(path)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with _LOG_LOCK, log_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
            handle.flush()
    except OSError:
        # Logging must not break the Activity; the harness will time out if the
        # log is unavailable.
        pass


def _matches_rule(
    rule: dict[str, Any],
    *,
    activity_name: str,
    step: int | None,
    attempt: int,
) -> bool:
    if rule.get("activity") not in (None, activity_name):
        return False
    if "step" in rule and rule["step"] is not None and rule["step"] != step:
        return False
    if "attempt" in rule and rule["attempt"] is not None and rule["attempt"] != attempt:
        return False
    if "attempts" in rule and rule["attempts"] is not None:
        attempts = rule["attempts"]
        if attempts != "all" and attempt not in attempts:
            return False
    return True


def _find_rule(
    rules: Any,
    *,
    activity_name: str,
    step: int | None,
    attempt: int,
) -> dict[str, Any] | None:
    if not isinstance(rules, list):
        return None
    for rule in rules:
        if isinstance(rule, dict) and _matches_rule(
            rule, activity_name=activity_name, step=step, attempt=attempt
        ):
            return rule
    return None


async def _wait_gate(rule: dict[str, Any]) -> bool:
    gate_file = rule.get("gate_file")
    timeout = float(rule.get("timeout_seconds", 30.0))
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if gate_file and Path(gate_file).exists():
            return True
        await asyncio.sleep(0.05)
    return False


async def _maybe_raise_error(
    config: dict[str, Any],
    *,
    activity_name: str,
    step: int | None,
    attempt: int,
    job_id: str | None,
) -> None:
    rule = _find_rule(
        config.get("errors"),
        activity_name=activity_name,
        step=step,
        attempt=attempt,
    )
    if rule is None:
        return
    kind = str(rule.get("kind", "transient"))
    error_type = str(
        rule.get("type")
        or ("InvalidInput" if kind == "permanent" else "TransientError")
    )
    message = str(rule.get("message") or f"{activity_name} {kind} failure")
    non_retryable = kind == "permanent" or bool(rule.get("non_retryable", False))
    _log_attempt(
        activity_name,
        attempt=attempt,
        step=step,
        job_id=job_id,
        outcome="failed",
        error_type=error_type,
        error_message=message,
        non_retryable=non_retryable,
    )
    raise ApplicationError(message, type=error_type, non_retryable=non_retryable)


async def _maybe_gate(
    config: dict[str, Any],
    *,
    activity_name: str,
    step: int | None,
    attempt: int,
    job_id: str | None,
) -> None:
    rule = _find_rule(
        config.get("gates"),
        activity_name=activity_name,
        step=step,
        attempt=attempt,
    )
    if rule is None:
        return
    timeout = float(rule.get("timeout_seconds", 30.0))
    _log_attempt(
        activity_name,
        attempt=attempt,
        step=step,
        job_id=job_id,
        outcome="gated",
        gate_timeout_seconds=timeout,
    )
    released = await _wait_gate(rule)
    _log_attempt(
        activity_name,
        attempt=attempt,
        step=step,
        job_id=job_id,
        outcome="gate_released" if released else "gate_timeout",
    )


def _find_decision(config: dict[str, Any], step: int) -> dict[str, Any] | None:
    decisions = config.get("decisions")
    if isinstance(decisions, dict):
        spec = decisions.get(str(step))
        return spec if isinstance(spec, dict) else None
    if isinstance(decisions, list):
        for spec in decisions:
            if isinstance(spec, dict) and spec.get("step") == step:
                return spec
    return None


def _decision_result_from_spec(
    spec: dict[str, Any], input: DecideInput
) -> DecisionResult:
    action = spec.get("action")
    if action == ACTION_CALL_TOOL:
        tool_name = str(spec.get("tool_name", ""))
        arguments = dict(spec.get("arguments") or {})
        call_id = str(spec.get("tool_call_id") or f"call-{input.step_number}")
        decision = Decision(
            action=ACTION_CALL_TOOL,
            tool_name=tool_name,
            arguments=arguments,
            tool_call_id=call_id,
        )
        ai_message = MessageRecord(
            role="ai",
            content="",
            tool_calls=[{"name": tool_name, "args": arguments, "id": call_id}],
        )
        return DecisionResult(decision=decision, ai_message=ai_message)
    if action == ACTION_REQUEST_APPROVAL:
        report = str(spec.get("report", ""))
        draft_id = str(
            spec.get("draft_id") or f"{input.job_id}:draft:{input.step_number}"
        )
        tool_call_id = spec.get("tool_call_id")
        decision = Decision(
            action=ACTION_REQUEST_APPROVAL,
            draft_id=draft_id,
            report=report,
            tool_call_id=str(tool_call_id) if tool_call_id else None,
        )
        ai_message = MessageRecord(role="ai", content=report)
        return DecisionResult(decision=decision, ai_message=ai_message)
    if action == ACTION_COMPLETE:
        report = str(spec.get("report", ""))
        decision = Decision(action=ACTION_COMPLETE, report=report)
        ai_message = MessageRecord(role="ai", content=report)
        return DecisionResult(decision=decision, ai_message=ai_message)
    raise ApplicationError(
        f"unknown scripted action: {action!r}",
        type="InvalidInput",
        non_retryable=True,
    )


def _find_tool_result(
    config: dict[str, Any], step: int, tool_name: str
) -> dict[str, Any] | None:
    results = config.get("tool_results")
    if isinstance(results, dict):
        spec = results.get(str(step))
        return spec if isinstance(spec, dict) else None
    if isinstance(results, list):
        for spec in results:
            if not isinstance(spec, dict) or spec.get("step") != step:
                continue
            if spec.get("tool_name") not in (None, tool_name):
                continue
            return spec
    return None


@activity.defn(name="decide_next_action")
async def sim_decide_next_action(input: DecideInput) -> DecisionResult:
    """Return a scripted decision for ``input.step_number``."""
    attempt = _current_attempt()
    config = load_sim_config()
    step = input.step_number
    delay_rule = _find_rule(
        config.get("delays"),
        activity_name="decide_next_action",
        step=step,
        attempt=attempt,
    )
    _log_attempt(
        "decide_next_action",
        attempt=attempt,
        step=step,
        job_id=input.job_id,
        outcome="started",
        delay_seconds=float(delay_rule.get("seconds", 0)) if delay_rule else None,
    )
    await _maybe_raise_error(
        config,
        activity_name="decide_next_action",
        step=step,
        attempt=attempt,
        job_id=input.job_id,
    )
    await _maybe_gate(
        config,
        activity_name="decide_next_action",
        step=step,
        attempt=attempt,
        job_id=input.job_id,
    )
    if delay_rule:
        await asyncio.sleep(float(delay_rule.get("seconds", 0)))

    if input.approval_granted and input.pending_draft is not None:
        result = DecisionResult(
            decision=Decision(action=ACTION_COMPLETE, report=input.pending_draft),
            ai_message=None,
        )
        _log_attempt(
            "decide_next_action",
            attempt=attempt,
            step=step,
            job_id=input.job_id,
            outcome="succeeded",
            decision=ACTION_COMPLETE,
            short_circuit=True,
        )
        return result

    spec = _find_decision(config, step)
    if spec is None:
        message = f"no scripted decision for step {step}"
        _log_attempt(
            "decide_next_action",
            attempt=attempt,
            step=step,
            job_id=input.job_id,
            outcome="failed",
            error_type="InvalidInput",
            error_message=message,
            non_retryable=True,
        )
        raise ApplicationError(message, type="InvalidInput", non_retryable=True)
    try:
        result = _decision_result_from_spec(spec, input)
    except ApplicationError as exc:
        _log_attempt(
            "decide_next_action",
            attempt=attempt,
            step=step,
            job_id=input.job_id,
            outcome="failed",
            error_type=getattr(exc, "type", type(exc).__name__),
            error_message=str(exc),
            non_retryable=exc.non_retryable,
        )
        raise
    _log_attempt(
        "decide_next_action",
        attempt=attempt,
        step=step,
        job_id=input.job_id,
        outcome="succeeded",
        decision=result.decision.action,
        tool_name=result.decision.tool_name,
    )
    return result


@activity.defn(name="execute_tool")
async def sim_execute_tool(input: ToolInput) -> ToolResult:
    """Return a scripted tool result for ``input.step_number``."""
    attempt = _current_attempt()
    config = load_sim_config()
    step = input.step_number
    delay_rule = _find_rule(
        config.get("delays"),
        activity_name="execute_tool",
        step=step,
        attempt=attempt,
    )
    _log_attempt(
        "execute_tool",
        attempt=attempt,
        step=step,
        job_id=input.job_id,
        outcome="started",
        tool_name=input.tool_name,
        delay_seconds=float(delay_rule.get("seconds", 0)) if delay_rule else None,
    )
    await _maybe_raise_error(
        config,
        activity_name="execute_tool",
        step=step,
        attempt=attempt,
        job_id=input.job_id,
    )
    await _maybe_gate(
        config,
        activity_name="execute_tool",
        step=step,
        attempt=attempt,
        job_id=input.job_id,
    )
    if delay_rule:
        await asyncio.sleep(float(delay_rule.get("seconds", 0)))

    spec = _find_tool_result(config, step, input.tool_name)
    if spec is None:
        result = ToolResult(
            tool_name=input.tool_name,
            content=f"result for {input.tool_name}",
        )
    else:
        result = ToolResult(
            tool_name=str(spec.get("tool_name", input.tool_name)),
            content=str(spec.get("content", f"result for {input.tool_name}")),
            is_error=bool(spec.get("is_error", False)),
        )
    _log_attempt(
        "execute_tool",
        attempt=attempt,
        step=step,
        job_id=input.job_id,
        outcome="succeeded",
        tool_name=result.tool_name,
        is_error=result.is_error,
        content_length=len(result.content),
    )
    return result


@activity.defn(name="publish_report")
async def sim_publish_report(input: PublishInput) -> PublishResult:
    """Call the real publication store, then optionally simulate a lost ack."""
    attempt = _current_attempt()
    config = load_sim_config()
    delay_rule = _find_rule(
        config.get("delays"),
        activity_name="publish_report",
        step=None,
        attempt=attempt,
    )
    _log_attempt(
        "publish_report",
        attempt=attempt,
        step=None,
        job_id=input.job_id,
        outcome="started",
        idempotency_key=input.idempotency_key,
        delay_seconds=float(delay_rule.get("seconds", 0)) if delay_rule else None,
    )
    await _maybe_raise_error(
        config,
        activity_name="publish_report",
        step=None,
        attempt=attempt,
        job_id=input.job_id,
    )
    await _maybe_gate(
        config,
        activity_name="publish_report",
        step=None,
        attempt=attempt,
        job_id=input.job_id,
    )
    if delay_rule:
        await asyncio.sleep(float(delay_rule.get("seconds", 0)))

    store = get_publication_store()
    if not isinstance(store, SqlitePublicationStore):
        message = "publication store is not SqlitePublicationStore"
        _log_attempt(
            "publish_report",
            attempt=attempt,
            step=None,
            job_id=input.job_id,
            outcome="failed",
            error_type="ConfigurationError",
            error_message=message,
            non_retryable=True,
        )
        raise ApplicationError(message, type="ConfigurationError", non_retryable=True)
    result = await asyncio.to_thread(
        store.publish,
        input.job_id,
        input.tenant_id,
        input.report_uri,
        input.idempotency_key,
    )
    _log_attempt(
        "publish_report",
        attempt=attempt,
        step=None,
        job_id=input.job_id,
        outcome="published",
        publication_id=result.publication_id,
        duplicate=result.duplicate,
        idempotency_key=result.idempotency_key,
    )

    publish_config = config.get("publish")
    if isinstance(publish_config, dict):
        lost_ack = publish_config.get("lost_ack")
        lost_ack_attempts = publish_config.get("lost_ack_attempts", [1])
        if isinstance(lost_ack_attempts, int):
            lost_ack_attempts = [lost_ack_attempts]
        applies = bool(lost_ack) and (
            lost_ack_attempts == "all" or attempt in lost_ack_attempts
        )
        if applies:
            if lost_ack == "error":
                message = str(
                    publish_config.get("message", "lost publication acknowledgment")
                )
                _log_attempt(
                    "publish_report",
                    attempt=attempt,
                    step=None,
                    job_id=input.job_id,
                    outcome="lost_ack",
                    error_type="LostAck",
                    error_message=message,
                    publication_id=result.publication_id,
                    duplicate=result.duplicate,
                )
                raise ApplicationError(message, type="LostAck")
            if lost_ack == "block":
                block_seconds = float(publish_config.get("block_seconds", 30.0))
                _log_attempt(
                    "publish_report",
                    attempt=attempt,
                    step=None,
                    job_id=input.job_id,
                    outcome="blocked",
                    block_seconds=block_seconds,
                    publication_id=result.publication_id,
                    duplicate=result.duplicate,
                )
                await asyncio.sleep(block_seconds)
            else:
                message = f"unknown lost_ack mode: {lost_ack!r}"
                _log_attempt(
                    "publish_report",
                    attempt=attempt,
                    step=None,
                    job_id=input.job_id,
                    outcome="failed",
                    error_type="ConfigurationError",
                    error_message=message,
                    non_retryable=True,
                )
                raise ApplicationError(
                    message, type="ConfigurationError", non_retryable=True
                )

    _log_attempt(
        "publish_report",
        attempt=attempt,
        step=None,
        job_id=input.job_id,
        outcome="succeeded",
        publication_id=result.publication_id,
        duplicate=result.duplicate,
        idempotency_key=result.idempotency_key,
    )
    return result


__all__ = [
    "load_sim_config",
    "sim_decide_next_action",
    "sim_execute_tool",
    "sim_publish_report",
]
