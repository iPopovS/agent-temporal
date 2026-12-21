"""Focused tests for Workflow/Activity policy construction and error handling.

These tests do not need a Temporal server: they cover the pure policy and
classification helpers plus Activity behaviour through ``ActivityEnvironment``.
Workflow-level retry and deadline behaviour is covered end-to-end in
``tests/test_agent_job_workflow.py``.
"""

from __future__ import annotations

import dataclasses
import json
import logging
import sqlite3
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest
from temporalio.exceptions import ActivityError, ApplicationError, TimeoutType
from temporalio.exceptions import TimeoutError as ActivityTimeoutError
from temporalio.testing import ActivityEnvironment

from openviking_agent.temporal import activities as activities_module
from openviking_agent.temporal.activities import (
    ALL_ACTIVITIES,
    classify_llm_error,
    classify_storage_error,
    classify_tool_error,
    decide_next_action,
    execute_tool,
    publish_report,
)
from openviking_agent.temporal.models import (
    ACTIVITY_ERROR_CONFIGURATION,
    ACTIVITY_ERROR_INVALID_INPUT,
    ACTIVITY_ERROR_LLM,
    ACTIVITY_ERROR_PERMISSION_DENIED,
    ACTIVITY_ERROR_STORAGE,
    ACTIVITY_ERROR_TOOL,
    DecideInput,
    MessageRecord,
    PublishInput,
    ToolInput,
)
from openviking_agent.temporal.observability import bounded, redact
from openviking_agent.temporal.workflows import (
    ACTIVITY_POLICIES,
    DECIDE_POLICY,
    PUBLISH_POLICY,
    STORAGE_POLICY,
    TOOL_POLICY,
    DeadlineExpired,
    _retry_policy,
    activity_failure_error,
    activity_policy,
    activity_type_name,
    bound_activity_timeouts,
    max_attempts_for_job,
    publish_idempotency_key,
)

ALL_POLICIES = (DECIDE_POLICY, TOOL_POLICY, STORAGE_POLICY, PUBLISH_POLICY)

PERMANENT_ERROR_TYPES = (
    ACTIVITY_ERROR_CONFIGURATION,
    ACTIVITY_ERROR_INVALID_INPUT,
    ACTIVITY_ERROR_PERMISSION_DENIED,
)


# ---------------------------------------------------------------------------
# Policy construction and timeout bounding
# ---------------------------------------------------------------------------


def test_every_registered_activity_has_an_explicit_bounded_policy():
    registered = {activity_type_name(fn) for fn in ALL_ACTIVITIES}
    assert set(ACTIVITY_POLICIES) == registered
    for fn in ALL_ACTIVITIES:
        policy = activity_policy(fn)
        assert policy is ACTIVITY_POLICIES[activity_type_name(fn)]
        assert policy.start_to_close_timeout > timedelta(0)
        assert policy.schedule_to_close_timeout >= policy.start_to_close_timeout
        retry = policy.retry_policy
        assert retry.maximum_attempts >= 1
        assert retry.initial_interval > timedelta(0)
        assert retry.maximum_interval >= retry.initial_interval
        assert retry.backoff_coefficient > 1
        for error_type in PERMANENT_ERROR_TYPES:
            assert error_type in retry.non_retryable_error_types


def test_tool_policy_marks_configuration_errors_non_retryable():
    assert (
        ACTIVITY_ERROR_CONFIGURATION
        in TOOL_POLICY.retry_policy.non_retryable_error_types
    )


def test_publish_policy_is_dedicated_and_bounded():
    assert activity_policy(publish_report) is PUBLISH_POLICY
    assert PUBLISH_POLICY.retry_policy.maximum_attempts == 5
    assert PUBLISH_POLICY.start_to_close_timeout > timedelta(0)
    assert PUBLISH_POLICY.schedule_to_close_timeout >= (
        PUBLISH_POLICY.start_to_close_timeout
    )


def test_retry_policy_rejects_unbounded_attempts():
    with pytest.raises(ValueError):
        _retry_policy(maximum_attempts=0)


def test_bound_activity_timeouts_caps_both_timeouts_by_remaining():
    remaining = timedelta(seconds=10)
    start, schedule = bound_activity_timeouts(remaining, DECIDE_POLICY)
    assert start == remaining
    assert schedule == remaining

    start, schedule = bound_activity_timeouts(timedelta(hours=1), DECIDE_POLICY)
    assert start == DECIDE_POLICY.start_to_close_timeout
    assert schedule == DECIDE_POLICY.schedule_to_close_timeout


@pytest.mark.parametrize("remaining", [timedelta(0), timedelta(seconds=-1)])
def test_bound_activity_timeouts_rejects_expired_deadline(remaining):
    with pytest.raises(DeadlineExpired):
        bound_activity_timeouts(remaining, TOOL_POLICY)


def test_bound_timeouts_never_exceed_the_remaining_deadline():
    for seconds in (0.5, 5, 45, 121, 600, 3600):
        remaining = timedelta(seconds=seconds)
        for policy in ALL_POLICIES:
            start, schedule = bound_activity_timeouts(remaining, policy)
            assert start <= remaining
            assert schedule <= remaining
            assert start <= schedule


def test_max_attempts_for_job_is_bounded_by_max_steps():
    assert max_attempts_for_job(16) == {
        "decide_next_action": 48,
        "execute_tool": 48,
        "save_draft": 3,
        "save_final_report": 3,
        "publish_report": 5,
    }
    assert sum(max_attempts_for_job(16).values()) == 107


def test_publish_idempotency_key_is_stable_for_the_same_job():
    assert publish_idempotency_key("job-1") == "job-1:publish:final"
    assert publish_idempotency_key("job-1") == publish_idempotency_key("job-1")
    assert publish_idempotency_key("job-2") != publish_idempotency_key("job-1")


# ---------------------------------------------------------------------------
# Terminal Activity error mapping
# ---------------------------------------------------------------------------


def _activity_error(activity_type: str, cause: BaseException | None) -> ActivityError:
    error = ActivityError(
        "activity failed",
        scheduled_event_id=1,
        started_event_id=2,
        identity="worker",
        activity_type=activity_type,
        activity_id="1",
        retry_state=None,
    )
    error.__cause__ = cause
    return error


def test_activity_failure_error_keeps_permanent_error_type():
    cause = ApplicationError(
        "Missing environment variable(s): MODEL", type=ACTIVITY_ERROR_CONFIGURATION
    )
    message = activity_failure_error(_activity_error("decide_next_action", cause))
    assert message == (
        "activity_failed:decide_next_action:ConfigurationError: "
        "Missing environment variable(s): MODEL"
    )


def test_activity_failure_error_reports_retry_exhausted_type():
    cause = ApplicationError(
        "LLM call failed (LLMError): RateLimitError: slow down",
        type=ACTIVITY_ERROR_LLM,
        non_retryable=False,
    )
    message = activity_failure_error(_activity_error("decide_next_action", cause))
    assert message.startswith("activity_failed:decide_next_action:LLMError: ")
    assert "slow down" in message


def test_activity_failure_error_reports_timeout_type():
    cause = ActivityTimeoutError(
        "timed out", type=TimeoutType.SCHEDULE_TO_CLOSE, last_heartbeat_details=[]
    )
    message = activity_failure_error(_activity_error("execute_tool", cause))
    assert message == "activity_timeout:execute_tool:SCHEDULE_TO_CLOSE"


def test_activity_failure_error_bounds_unknown_causes():
    message = activity_failure_error(
        _activity_error("execute_tool", RuntimeError("x" * 1000))
    )
    assert message.startswith("activity_failed:execute_tool:RuntimeError: ")
    assert len(message) < 400
    missing = activity_failure_error(_activity_error("execute_tool", None))
    assert missing == "activity_failed:execute_tool: activity failed"


# ---------------------------------------------------------------------------
# Error classification
# ---------------------------------------------------------------------------


class _StatusError(Exception):
    def __init__(self, status_code: int) -> None:
        super().__init__(f"status {status_code}")
        self.status_code = status_code


@pytest.mark.parametrize("status", [408, 409, 429, 500, 503])
def test_classify_llm_error_retries_transient_statuses(status):
    assert classify_llm_error(_StatusError(status)) == (ACTIVITY_ERROR_LLM, True)


@pytest.mark.parametrize("status", [400, 401, 402, 403, 404, 413, 422])
def test_classify_llm_error_fails_permanent_statuses_without_retry(status):
    assert classify_llm_error(_StatusError(status)) == (
        ACTIVITY_ERROR_CONFIGURATION,
        False,
    )


def test_classify_llm_error_retries_network_and_unknown_failures():
    assert classify_llm_error(TimeoutError("timed out")) == (ACTIVITY_ERROR_LLM, True)
    assert classify_llm_error(RuntimeError("boom")) == (ACTIVITY_ERROR_LLM, True)


def test_classify_llm_error_reads_openai_status_codes():
    import httpx
    import openai

    request = httpx.Request("POST", "http://llm.invalid/v1/chat/completions")
    auth = openai.AuthenticationError(
        "bad key", response=httpx.Response(401, request=request), body=None
    )
    assert classify_llm_error(auth) == (ACTIVITY_ERROR_CONFIGURATION, False)

    rate = openai.RateLimitError(
        "slow down", response=httpx.Response(429, request=request), body=None
    )
    assert classify_llm_error(rate) == (ACTIVITY_ERROR_LLM, True)

    server = openai.InternalServerError(
        "oops", response=httpx.Response(503, request=request), body=None
    )
    assert classify_llm_error(server) == (ACTIVITY_ERROR_LLM, True)

    connection = openai.APIConnectionError(request=request)
    assert classify_llm_error(connection) == (ACTIVITY_ERROR_LLM, True)


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (NotImplementedError("nope"), (ACTIVITY_ERROR_INVALID_INPUT, False)),
        (ValueError("bad args"), (ACTIVITY_ERROR_INVALID_INPUT, False)),
        (TypeError("bad type"), (ACTIVITY_ERROR_INVALID_INPUT, False)),
        (PermissionError("denied"), (ACTIVITY_ERROR_PERMISSION_DENIED, False)),
        (FileNotFoundError("missing"), (ACTIVITY_ERROR_CONFIGURATION, False)),
        (RuntimeError("backend down"), (ACTIVITY_ERROR_TOOL, True)),
        (OSError("connection reset"), (ACTIVITY_ERROR_TOOL, True)),
    ],
)
def test_classify_tool_error(exc, expected):
    assert classify_tool_error(exc) == expected


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (
            sqlite3.OperationalError("database is locked"),
            (ACTIVITY_ERROR_STORAGE, True),
        ),
        (
            sqlite3.OperationalError("unable to open database file"),
            (ACTIVITY_ERROR_CONFIGURATION, False),
        ),
        (
            sqlite3.IntegrityError("UNIQUE constraint failed"),
            (ACTIVITY_ERROR_STORAGE, True),
        ),
        (
            sqlite3.DatabaseError("file is not a database"),
            (ACTIVITY_ERROR_CONFIGURATION, False),
        ),
        (PermissionError("denied"), (ACTIVITY_ERROR_PERMISSION_DENIED, False)),
        (FileNotFoundError("missing"), (ACTIVITY_ERROR_CONFIGURATION, False)),
        (ValueError("bad"), (ACTIVITY_ERROR_INVALID_INPUT, False)),
        (OSError("disk full"), (ACTIVITY_ERROR_STORAGE, True)),
    ],
)
def test_classify_storage_error(exc, expected):
    assert classify_storage_error(exc) == expected



# ---------------------------------------------------------------------------
# Usage, redaction and log payload helpers
# ---------------------------------------------------------------------------


def test_extract_usage_only_uses_provider_reported_counts():
    from langchain_core.messages import AIMessage

    reported = AIMessage(
        content="ok",
        usage_metadata={"input_tokens": 10, "output_tokens": 5, "total_tokens": 15},
    )
    assert activities_module._extract_usage(reported) == {
        "input_tokens": 10,
        "output_tokens": 5,
        "total_tokens": 15,
    }
    assert activities_module._extract_usage(AIMessage(content="ok")) is None
    assert activities_module._extract_usage(object()) is None


def test_redact_hides_configured_secrets(monkeypatch):
    monkeypatch.setenv("LLM_API_KEY", "sk-super-secret-value")
    text = "request failed with Authorization: Bearer sk-super-secret-value"
    redacted = redact(text)
    assert "sk-super-secret-value" not in redacted
    assert "[REDACTED]" in redacted


def test_bounded_collapses_whitespace_and_truncates():
    assert bounded("a\n b   c") == "a b c"
    truncated = bounded("x" * 1000)
    assert len(truncated) == 300
    assert truncated.endswith("…")


# ---------------------------------------------------------------------------
# Activity error classification and structured logs
# ---------------------------------------------------------------------------


def _decide_input(**overrides: Any) -> DecideInput:
    defaults: dict[str, Any] = {
        "job_id": "job-1",
        "tenant_id": "tenant-test",
        "question": "Who is the individual?",
        "document_ids": [],
        "messages": [MessageRecord(role="human", content="Who is the individual?")],
        "step_number": 0,
        "max_steps": 16,
        "require_approval": False,
        "approval_granted": False,
        "pending_draft": None,
    }
    defaults.update(overrides)
    return DecideInput(**defaults)


def _model_failure(exc: Exception) -> Callable[..., Any]:
    def _raise(*args: Any, **kwargs: Any) -> Any:
        raise exc

    return _raise


@pytest.mark.asyncio
async def test_decide_next_action_missing_configuration_is_non_retryable(monkeypatch):
    from openviking_agent import agent

    monkeypatch.setenv("LLM_API_KEY", "sk-super-secret-value")

    def _missing() -> Any:
        raise RuntimeError("Missing environment variable(s): MODEL.")

    monkeypatch.setattr(agent, "make_model", _missing)
    env = ActivityEnvironment()
    with pytest.raises(ApplicationError) as exc_info:
        await env.run(decide_next_action, _decide_input())

    error = exc_info.value
    assert error.type == ACTIVITY_ERROR_CONFIGURATION
    assert error.non_retryable is True
    assert "sk-super-secret-value" not in error.message


@pytest.mark.asyncio
async def test_decide_next_action_auth_error_is_non_retryable(monkeypatch):
    import httpx
    import openai

    from openviking_agent import agent

    request = httpx.Request("POST", "http://llm.invalid/v1/chat/completions")
    auth_error = openai.AuthenticationError(
        "Incorrect API key provided: sk-super-secret-value",
        response=httpx.Response(401, request=request),
        body=None,
    )
    monkeypatch.setenv("LLM_API_KEY", "sk-super-secret-value")
    monkeypatch.setattr(agent, "make_model", lambda: object())
    monkeypatch.setattr(agent, "next_ai_message", _model_failure(auth_error))
    env = ActivityEnvironment()
    with pytest.raises(ApplicationError) as exc_info:
        await env.run(decide_next_action, _decide_input())

    error = exc_info.value
    assert error.type == ACTIVITY_ERROR_CONFIGURATION
    assert error.non_retryable is True
    assert error.message.startswith("LLM call failed (ConfigurationError): ")
    assert "AuthenticationError" in error.message
    assert "sk-super-secret-value" not in error.message


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [429, 503])
async def test_decide_next_action_transient_llm_error_is_retryable(monkeypatch, status):
    import httpx
    import openai

    from openviking_agent import agent

    request = httpx.Request("POST", "http://llm.invalid/v1/chat/completions")
    provider_error = openai.APIStatusError(
        "temporary failure",
        response=httpx.Response(status, request=request),
        body=None,
    )
    monkeypatch.setattr(agent, "make_model", lambda: object())
    monkeypatch.setattr(agent, "next_ai_message", _model_failure(provider_error))
    env = ActivityEnvironment()
    with pytest.raises(ApplicationError) as exc_info:
        await env.run(decide_next_action, _decide_input())

    error = exc_info.value
    assert error.type == ACTIVITY_ERROR_LLM
    assert error.non_retryable is False


@pytest.mark.asyncio
async def test_decide_next_action_unknown_llm_failure_stays_retryable(monkeypatch):
    from openviking_agent import agent

    monkeypatch.setattr(agent, "make_model", lambda: object())
    monkeypatch.setattr(
        agent, "next_ai_message", _model_failure(RuntimeError("socket closed"))
    )
    env = ActivityEnvironment()
    with pytest.raises(ApplicationError) as exc_info:
        await env.run(decide_next_action, _decide_input())

    error = exc_info.value
    assert error.type == ACTIVITY_ERROR_LLM
    assert error.non_retryable is False
    assert "RuntimeError" in error.message



class _ExplodingTool:
    def __init__(self, exc: Exception) -> None:
        self._exc = exc

    def invoke(self, arguments: dict[str, Any]) -> str:
        raise self._exc


class _FakeBrowseTool:
    def invoke(self, arguments: dict[str, Any]) -> str:
        return "2 entries under viking://resources/multihoprag"


class _ExplodingStore:
    def __init__(self, exc: Exception) -> None:
        self._exc = exc

    def publish(self, *args: Any, **kwargs: Any) -> Any:
        raise self._exc


def _tool_input(tool_name: str = "browse") -> ToolInput:
    return ToolInput(
        job_id="job-1",
        tenant_id="tenant-test",
        document_ids=[],
        step_number=2,
        tool_name=tool_name,
        arguments={},
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("exc", "expected_type", "expected_retryable"),
    [
        (NotImplementedError("unsupported"), ACTIVITY_ERROR_INVALID_INPUT, False),
        (ValueError("bad arguments"), ACTIVITY_ERROR_INVALID_INPUT, False),
        (PermissionError("denied"), ACTIVITY_ERROR_PERMISSION_DENIED, False),
        (FileNotFoundError("no corpus"), ACTIVITY_ERROR_CONFIGURATION, False),
        (RuntimeError("backend down"), ACTIVITY_ERROR_TOOL, True),
    ],
)
async def test_execute_tool_classifies_failures(
    monkeypatch, exc, expected_type, expected_retryable
):
    from openviking_agent.temporal import retrieval

    monkeypatch.setattr(
        retrieval, "get_tool_registry", lambda: {"browse": _ExplodingTool(exc)}
    )
    env = ActivityEnvironment()
    with pytest.raises(ApplicationError) as exc_info:
        await env.run(execute_tool, _tool_input())

    error = exc_info.value
    assert error.type == expected_type
    assert error.non_retryable is (not expected_retryable)
    assert type(exc).__name__ in error.message


def _publish_input() -> PublishInput:
    return PublishInput(
        job_id="job-1",
        tenant_id="tenant-test",
        report_uri="file:///tmp/final.md",
        idempotency_key="job-1:publish:final",
        step_number=1,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("exc", "expected_type", "expected_non_retryable"),
    [
        (
            sqlite3.OperationalError("database is locked"),
            ACTIVITY_ERROR_STORAGE,
            False,
        ),
        (
            sqlite3.OperationalError("unable to open database file"),
            ACTIVITY_ERROR_CONFIGURATION,
            True,
        ),
        (
            sqlite3.DatabaseError("file is not a database"),
            ACTIVITY_ERROR_CONFIGURATION,
            True,
        ),
    ],
)
async def test_publish_report_classifies_storage_failures(
    monkeypatch, exc, expected_type, expected_non_retryable
):
    monkeypatch.setattr(
        activities_module, "get_publication_store", lambda: _ExplodingStore(exc)
    )
    env = ActivityEnvironment()
    with pytest.raises(ApplicationError) as exc_info:
        await env.run(publish_report, _publish_input())

    error = exc_info.value
    assert error.type == expected_type
    assert error.non_retryable is expected_non_retryable
    assert type(exc).__name__ in error.message


@pytest.mark.asyncio
async def test_activity_logs_carry_job_step_activity_and_attempt(monkeypatch, caplog):
    from openviking_agent.temporal import retrieval

    monkeypatch.setattr(
        retrieval, "get_tool_registry", lambda: {"browse": _FakeBrowseTool()}
    )
    monkeypatch.setenv("LLM_API_KEY", "sk-super-secret-value")
    env = ActivityEnvironment()
    env.info = dataclasses.replace(
        env.info, activity_type="execute_tool", attempt=3, workflow_id="job-1"
    )
    with caplog.at_level(logging.INFO, logger="temporalio.activity"):
        result = await env.run(execute_tool, _tool_input())
    assert result.content.startswith("2 entries")

    payloads = [
        json.loads(record.getMessage())
        for record in caplog.records
        if record.name == "temporalio.activity"
    ]
    completed = [item for item in payloads if item.get("event") == "tool_completed"]
    assert len(completed) == 1
    payload = completed[0]
    assert payload["component"] == "activity"
    assert payload["job_id"] == "job-1"
    assert payload["tenant_id"] == "tenant-test"
    assert payload["step_number"] == 2
    assert payload["activity"] == "execute_tool"
    assert payload["attempt"] == 3
    assert payload["workflow_id"] == "job-1"
    text = json.dumps(payloads)
    assert "sk-super-secret-value" not in text
    assert result.content not in text


@pytest.mark.asyncio
async def test_activity_failure_log_carries_classification_and_attempt(
    monkeypatch, caplog
):
    from openviking_agent.temporal import retrieval

    monkeypatch.setattr(
        retrieval,
        "get_tool_registry",
        lambda: {"browse": _ExplodingTool(ValueError("bad arguments"))},
    )
    env = ActivityEnvironment()
    env.info = dataclasses.replace(
        env.info, activity_type="execute_tool", attempt=2
    )
    with (
        caplog.at_level(logging.INFO, logger="temporalio.activity"),
        pytest.raises(ApplicationError),
    ):
        await env.run(execute_tool, _tool_input())

    payloads = [
        json.loads(record.getMessage())
        for record in caplog.records
        if record.name == "temporalio.activity"
    ]
    failed = [item for item in payloads if item.get("event") == "tool_failed"]
    assert len(failed) == 1
    payload = failed[0]
    assert payload["attempt"] == 2
    assert payload["error_type"] == ACTIVITY_ERROR_INVALID_INPUT
    assert payload["retryable"] is False
    assert payload["tool_name"] == "browse"

