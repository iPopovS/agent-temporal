"""Tests for structured Temporal logging, JSONL traces, and CLI trace compatibility."""

from __future__ import annotations

import asyncio
import dataclasses
import io
import json
import logging
import os
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from langchain_core.messages import AIMessage, ToolMessage
from temporalio import activity
from temporalio.client import Client
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment
from temporalio.worker import Worker

from openviking_agent import cli
from openviking_agent.temporal import retrieval, starter, worker
from openviking_agent.temporal.activities import (
    execute_tool,
    publish_report,
    save_draft,
    save_final_report,
)
from openviking_agent.temporal.logging import (
    REDACTED,
    SCHEMA_FIELDS,
    JobJsonlHandler,
    StructuredFormatter,
    build_log_fields,
    configure_logging,
    format_error,
    log_event,
    redact_value,
    remove_structured_handlers,
)
from openviking_agent.temporal.models import (
    ACTION_CALL_TOOL,
    ACTION_COMPLETE,
    DECISION_APPROVED,
    EVENT_APPROVAL_RESPONSE,
    STATUS_FAILED,
    STATUS_RUNNING,
    STATUS_SUCCEEDED,
    STATUS_WAITING_EVENT,
    TASK_QUEUE,
    ApprovalEvent,
    DecideInput,
    Decision,
    DecisionResult,
    JobInput,
    JobResult,
    JobState,
    MessageRecord,
    PublishResult,
    ToolInput,
    ToolResult,
)
from openviking_agent.temporal.workflows import AgentJobWorkflow
from openviking_agent.tracing import (
    StructuredTrace,
    open_structured_trace,
    structured_trace_path,
)

# ---------------------------------------------------------------------------
# Scripted fake Activities for workflow tests
# ---------------------------------------------------------------------------

_SCRIPTS: dict[str, list[DecisionResult]] = {}
_TOOL_RESULTS: dict[str, list[ToolResult]] = {}


@activity.defn(name="decide_next_action")
async def fake_decide_next_action(input: DecideInput) -> DecisionResult:
    if input.approval_granted and input.pending_draft is not None:
        return DecisionResult(
            decision=Decision(action=ACTION_COMPLETE, report=input.pending_draft),
            ai_message=None,
        )
    script = _SCRIPTS.get(input.job_id)
    if not script:
        raise ApplicationError(
            "no scripted decision", type="InvalidInput", non_retryable=True
        )
    return script.pop(0)


@activity.defn(name="execute_tool")
async def fake_execute_tool(input: ToolInput) -> ToolResult:
    results = _TOOL_RESULTS.get(input.job_id)
    if results:
        return results.pop(0)
    return ToolResult(
        tool_name=input.tool_name, content=f"result for {input.tool_name}"
    )


@pytest.fixture(autouse=True)
def _clear_scripts():
    _SCRIPTS.clear()
    _TOOL_RESULTS.clear()
    yield
    _SCRIPTS.clear()
    _TOOL_RESULTS.clear()


@pytest.fixture(autouse=True)
def _clean_structured_handlers():
    yield
    remove_structured_handlers()


@pytest.fixture
def temporal_address() -> str:
    return os.getenv("TEMPORAL_ADDRESS", "localhost:7233")


@pytest.fixture
def storage_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "reports"
    monkeypatch.setenv("REPORTS_DIR", str(root))
    monkeypatch.setenv("PUBLICATIONS_DB", str(root / "publications.db"))
    monkeypatch.setenv("PUBLICATIONS_DIR", str(root / "publications"))
    return root


def _job(
    *,
    job_id: str | None = None,
    deadline_seconds: float = 30.0,
    require_approval: bool = False,
    max_steps: int = 16,
    document_ids: list[str] | None = None,
) -> JobInput:
    now = datetime.now(UTC)
    job_id = job_id or f"job-{uuid.uuid4()}"
    return JobInput(
        job_id=job_id,
        tenant_id="tenant-test",
        created_at=now,
        deadline_at=now + timedelta(seconds=deadline_seconds),
        priority=0,
        idempotency_key=f"tenant-test:{job_id}",
        document_ids=document_ids or [],
        question="Who is the individual?",
        require_approval=require_approval,
        max_steps=max_steps,
    )


def _tool_decision(tool_name: str, arguments: dict, call_id: str) -> DecisionResult:
    return DecisionResult(
        decision=Decision(
            action=ACTION_CALL_TOOL,
            tool_name=tool_name,
            arguments=arguments,
            tool_call_id=call_id,
        ),
        ai_message=MessageRecord(
            role="ai",
            content="",
            tool_calls=[{"name": tool_name, "args": arguments, "id": call_id}],
        ),
    )


def _complete_decision(report: str) -> DecisionResult:
    return DecisionResult(
        decision=Decision(action=ACTION_COMPLETE, report=report),
        ai_message=MessageRecord(role="ai", content=report),
    )


@asynccontextmanager
async def _workflow_handle(client: Client, job: JobInput, *, activities=None):
    task_queue = f"test-agent-logs-{uuid.uuid4().hex[:8]}"
    acts = activities or [
        fake_decide_next_action,
        fake_execute_tool,
        save_draft,
        save_final_report,
        publish_report,
    ]
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow],
        activities=acts,
    ):
        handle = await client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        yield handle


def _records(caplog, event: str | None = None):
    records = [r for r in caplog.records if getattr(r, "event", None)]
    if event is not None:
        records = [r for r in records if r.event == event]
    return records


def _workflow_with_state(status: str) -> AgentJobWorkflow:
    wf = AgentJobWorkflow()
    wf._state = JobState(
        job_id="job-1",
        tenant_id="tenant-test",
        status=status,
        step_number=0,
        agent_state=[],
        completed_steps=[],
        deadline_at=datetime.now(UTC) + timedelta(minutes=1),
        approval_id="job-1:approval:0",
    )
    return wf


# ---------------------------------------------------------------------------
# Workflow and Activity logging tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_workflow_run_emits_correlated_structured_logs(
    temporal_address, storage_env, caplog
):
    caplog.set_level(logging.INFO)
    client = await Client.connect(temporal_address)
    job = _job()
    _SCRIPTS[job.job_id] = [
        _tool_decision("keyword_search", {"query": "ozempic"}, "call-1"),
        _complete_decision("The answer."),
    ]

    async with _workflow_handle(client, job) as handle:
        result = await asyncio.wait_for(handle.result(), timeout=30)

    assert result.status == STATUS_SUCCEEDED
    records = _records(caplog)
    started = [r for r in records if r.event == "workflow_started"]
    assert started
    assert started[0].job_id == job.job_id
    assert started[0].tenant_id == job.tenant_id
    assert started[0].workflow_id == job.job_id
    assert started[0].workflow_run_id
    assert started[0].workflow_type == "AgentJobWorkflow"
    assert started[0].step_number == 0
    assert started[0].outcome == "started"
    assert started[0].details["max_steps"] == job.max_steps
    assert started[0].details["require_approval"] is False
    assert "deadline_at" in started[0].details

    actions = [r for r in records if r.event == "decision_action"]
    assert [(r.step_number, r.decision) for r in actions] == [
        (0, ACTION_CALL_TOOL),
        (1, ACTION_COMPLETE),
    ]

    tool_started = [r for r in records if r.event == "tool_step_started"]
    tool_finished = [r for r in records if r.event == "tool_step_finished"]
    assert tool_started[0].tool_name == "keyword_search"
    assert tool_started[0].step_number == 0
    assert tool_finished[0].tool_name == "keyword_search"
    assert tool_finished[0].step_number == 0
    assert tool_finished[0].outcome == "succeeded"

    saved = [r for r in records if r.event == "final_report_saved"]
    published = [r for r in records if r.event == "report_published"]
    assert saved[0].step_number == 2
    assert published[0].publication_id == result.publication.publication_id
    assert published[0].duplicate is False

    finished = [r for r in records if r.event == "workflow_finished"]
    assert finished
    terminal = finished[-1]
    assert terminal.job_id == job.job_id
    assert terminal.tenant_id == job.tenant_id
    assert terminal.workflow_id == job.job_id
    assert terminal.step_number == 2
    assert terminal.outcome == "succeeded"
    assert terminal.status == STATUS_SUCCEEDED
    assert terminal.error is None


@pytest.mark.asyncio
async def test_activity_retry_logs_attempts(
    temporal_address, storage_env, caplog, monkeypatch
):
    caplog.set_level(logging.INFO)
    calls = {"n": 0}

    def flaky_run_tool(tool_name, arguments, scope):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("transient failure")
        return "ok"

    monkeypatch.setattr(retrieval, "run_tool", flaky_run_tool)
    client = await Client.connect(temporal_address)
    job = _job()
    _SCRIPTS[job.job_id] = [
        _tool_decision("keyword_search", {"query": "ozempic"}, "call-1"),
        _complete_decision("The answer."),
    ]

    async with _workflow_handle(
        client,
        job,
        activities=[
            fake_decide_next_action,
            execute_tool,
            save_draft,
            save_final_report,
            publish_report,
        ],
    ) as handle:
        result = await asyncio.wait_for(handle.result(), timeout=30)

    assert result.status == STATUS_SUCCEEDED
    assert calls["n"] == 2
    records = [
        r
        for r in _records(caplog)
        if getattr(r, "activity_name", None) == "execute_tool"
    ]
    started = [r for r in records if r.event == "activity_started"]
    assert {r.attempt for r in started} == {1, 2}
    failed = [r for r in records if r.event == "activity_failed"]
    succeeded = [r for r in records if r.event == "activity_succeeded"]
    assert failed and failed[0].attempt == 1
    assert succeeded and succeeded[0].attempt == 2
    for record in records:
        assert record.activity_id
        assert record.job_id == job.job_id
        assert record.tenant_id == job.tenant_id
        assert record.step_number == 0
        assert record.workflow_id == job.job_id
        assert record.workflow_type == "AgentJobWorkflow"


def test_approval_event_logs_acceptance_and_rejections(caplog):
    caplog.set_level(logging.INFO)
    event = ApprovalEvent(
        event_id="e1",
        job_id="job-1",
        event_type=EVENT_APPROVAL_RESPONSE,
        approval_id="job-1:approval:0",
        decision=DECISION_APPROVED,
    )

    waiting = _workflow_with_state(STATUS_WAITING_EVENT)
    ack = waiting.submit_event(event)
    assert ack.accepted is True
    duplicate = waiting.submit_event(event)
    assert duplicate.accepted is False
    assert duplicate.reason == "duplicate_event"

    running = _workflow_with_state(STATUS_RUNNING)
    invalid = running.submit_event(event)
    assert invalid.accepted is False
    assert invalid.reason == "not_waiting_for_approval"

    terminal = _workflow_with_state(STATUS_SUCCEEDED)
    late = terminal.submit_event(event)
    assert late.accepted is False
    assert late.reason == "job_terminal"

    records = _records(caplog, "approval_event")
    assert len(records) == 4
    accepted = records[0]
    assert accepted.event_id == "e1"
    assert accepted.event_type == EVENT_APPROVAL_RESPONSE
    assert accepted.accepted is True
    assert accepted.reason == "accepted"
    assert accepted.status == STATUS_WAITING_EVENT
    assert accepted.job_id == "job-1"
    assert accepted.approval_id == "job-1:approval:0"
    assert accepted.decision == DECISION_APPROVED
    assert accepted.outcome == "accepted"
    assert accepted.levelname == "INFO"

    duplicate_record = records[1]
    assert duplicate_record.accepted is False
    assert duplicate_record.reason == "duplicate_event"
    assert duplicate_record.outcome == "duplicate"
    assert duplicate_record.levelname == "WARNING"

    invalid_record = records[2]
    assert invalid_record.accepted is False
    assert invalid_record.reason == "not_waiting_for_approval"
    assert invalid_record.outcome == "rejected"
    assert invalid_record.levelname == "WARNING"

    terminal_record = records[3]
    assert terminal_record.accepted is False
    assert terminal_record.reason == "job_terminal"
    assert terminal_record.outcome == "rejected"
    assert terminal_record.levelname == "WARNING"


@pytest.mark.asyncio
async def test_terminal_failure_logs_error_without_secrets(
    temporal_address, storage_env, caplog, monkeypatch
):
    caplog.set_level(logging.INFO)

    def failing_run_tool(tool_name, arguments, scope):
        raise ApplicationError(
            "boom api_key=sk-supersecret1234567890",
            type="InvalidInput",
            non_retryable=True,
        )

    monkeypatch.setattr(retrieval, "run_tool", failing_run_tool)
    client = await Client.connect(temporal_address)
    job = _job()
    _SCRIPTS[job.job_id] = [
        _tool_decision("keyword_search", {"query": "ozempic"}, "call-1"),
    ]

    async with _workflow_handle(
        client,
        job,
        activities=[
            fake_decide_next_action,
            execute_tool,
            save_draft,
            save_final_report,
            publish_report,
        ],
    ) as handle:
        result = await asyncio.wait_for(handle.result(), timeout=30)

    assert result.status == STATUS_FAILED
    assert result.error is not None
    assert result.error.startswith("activity_failed:")
    finished = _records(caplog, "workflow_finished")
    assert finished
    terminal = finished[-1]
    assert terminal.outcome == "failed"
    assert terminal.status == STATUS_FAILED
    assert terminal.job_id == job.job_id
    assert terminal.tenant_id == job.tenant_id
    assert terminal.workflow_id == job.job_id
    assert terminal.step_number == 0
    assert terminal.error is not None
    assert "activity_failed" in terminal.error
    assert "sk-supersecret1234567890" not in terminal.error
    activity_failed = [
        r
        for r in _records(caplog, "activity_failed")
        if getattr(r, "activity_name", None) == "execute_tool"
    ]
    assert activity_failed
    assert activity_failed[0].error is not None
    assert "sk-supersecret1234567890" not in activity_failed[0].error
    assert REDACTED in activity_failed[0].error
    for record in caplog.records:
        text = record.getMessage()
        assert "sk-supersecret1234567890" not in text
        error = getattr(record, "error", None)
        if error:
            assert "sk-supersecret1234567890" not in str(error)


def test_redaction_and_truncation():
    long_text = "x" * 1000
    redacted = redact_value(
        {
            "api_key": "sk-secret1234567890",
            "nested": {"token": "abc", "safe": "ok"},
            "text": long_text,
        }
    )
    assert redacted["api_key"] == REDACTED
    assert redacted["nested"]["token"] == REDACTED
    assert redacted["nested"]["safe"] == "ok"
    assert "truncated" in redacted["text"]
    assert len(redacted["text"]) < len(long_text)

    error = format_error(RuntimeError("boom api_key=sk-secret1234567890"))
    assert error is not None
    assert "sk-secret1234567890" not in error
    assert REDACTED in error

    record = logging.LogRecord("test", logging.INFO, __file__, 1, "message", (), None)
    record.event = "test_event"
    record.job_id = "job-1"
    record.details = {"api_key": "secret", "text": long_text}
    payload = json.loads(StructuredFormatter().format(record))
    for field in SCHEMA_FIELDS:
        assert field in payload
    assert payload["event"] == "test_event"
    assert payload["job_id"] == "job-1"
    assert payload["details"]["api_key"] == REDACTED
    assert "truncated" in payload["details"]["text"]
    assert payload["timestamp"]
    assert payload["level"] == "INFO"


# ---------------------------------------------------------------------------
# Structured trace, CLI trace, worker and starter logging tests
# ---------------------------------------------------------------------------


def test_structured_trace_and_job_jsonl_handler(tmp_path: Path):
    path = structured_trace_path(tmp_path, "job-1")
    assert path == tmp_path / "temporal" / "job-1.jsonl"
    with open_structured_trace(tmp_path, "job-1") as trace:
        assert isinstance(trace, StructuredTrace)
        trace.write({"event": "workflow_started", "job_id": "job-1"})
    lines = path.read_text(encoding="utf-8").splitlines()
    assert json.loads(lines[0])["event"] == "workflow_started"

    handler = JobJsonlHandler(tmp_path)
    logger = logging.getLogger("test.job.jsonl")
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    try:
        logger.info(
            "started",
            extra=build_log_fields(
                "workflow_started", job_id="job-2", tenant_id="tenant-test"
            ),
        )
    finally:
        logger.removeHandler(handler)
        handler.close()
    path2 = structured_trace_path(tmp_path, "job-2")
    record = json.loads(path2.read_text(encoding="utf-8").splitlines()[0])
    assert record["event"] == "workflow_started"
    assert record["job_id"] == "job-2"
    assert record["tenant_id"] == "tenant-test"


def test_cli_main_writes_text_trace(tmp_path: Path, monkeypatch):
    class FakeAgent:
        def stream(self, input, config=None, stream_mode=None):
            yield {
                "agent": {
                    "messages": [
                        AIMessage(
                            content="",
                            tool_calls=[
                                {
                                    "name": "keyword_search",
                                    "args": {"query": "x"},
                                    "id": "c1",
                                }
                            ],
                        )
                    ]
                }
            }
            yield {
                "tools": {
                    "messages": [
                        ToolMessage(
                            content="result text",
                            tool_call_id="c1",
                            name="keyword_search",
                        )
                    ]
                }
            }
            yield {"agent": {"messages": [AIMessage(content="final answer")]}}

    monkeypatch.setattr(cli, "build_agent", lambda: FakeAgent())
    monkeypatch.setattr(cli, "close_client", lambda: None)
    monkeypatch.setattr(cli, "_configure_stdio", lambda: None)

    code = cli.main(["--trace-dir", str(tmp_path), "Who?"])
    assert code == 0
    traces = list(tmp_path.glob("trace-*.txt"))
    assert len(traces) == 1
    text = traces[0].read_text(encoding="utf-8")
    assert "[request]" in text
    assert "Who?" in text
    assert "[step 1 | call keyword_search]" in text
    assert "[step 1 | result keyword_search]" in text
    assert "[answer]" in text
    assert "final answer" in text


class _FakeHandle:
    def __init__(self, job_id: str) -> None:
        self.job_id = job_id

    async def result(self) -> JobResult:
        return JobResult(
            job_id=self.job_id,
            status=STATUS_SUCCEEDED,
            steps_completed=2,
            report="answer",
            report_uri="file:///tmp/final.md",
            publication=PublishResult(
                publication_id="pub-1",
                idempotency_key=f"{self.job_id}:publish:final",
                uri="file:///tmp/pub.json",
                duplicate=False,
            ),
        )


class _FakeClient:
    def __init__(self) -> None:
        self.start_calls: list[tuple[str, str, JobInput]] = []

    async def start_workflow(self, workflow, arg, *, id, task_queue, **kwargs):
        self.start_calls.append((id, task_queue, arg))
        return _FakeHandle(id)

    def get_workflow_handle(self, workflow_id, *, result_type=None, **kwargs):
        return _FakeHandle(workflow_id)


@pytest.mark.asyncio
async def test_starter_logs_job_creation_and_final_result(
    tmp_path: Path, monkeypatch, caplog
):
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("JOBS_DB", str(tmp_path / "jobs.db"))
    monkeypatch.setenv("TEMPORAL_TRACE_DIR", str(tmp_path / "traces"))
    fake_client = _FakeClient()

    class FakeClientFactory:
        @staticmethod
        async def connect(address: str) -> _FakeClient:
            return fake_client

    monkeypatch.setattr(starter, "Client", FakeClientFactory)
    code = await starter.main(["Who?", "--tenant", "tenant-a", "--job-id", "job-fixed"])
    assert code == 0
    records = _records(caplog)
    created = [r for r in records if r.event == "job_created"]
    finished = [r for r in records if r.event == "job_finished"]
    assert created
    assert created[0].job_id == "job-fixed"
    assert created[0].tenant_id == "tenant-a"
    assert created[0].workflow_id == "job-fixed"
    assert created[0].outcome == "started"
    assert finished
    assert finished[0].job_id == "job-fixed"
    assert finished[0].tenant_id == "tenant-a"
    assert finished[0].outcome == "succeeded"
    assert finished[0].status == STATUS_SUCCEEDED
    assert finished[0].publication_id == "pub-1"
    assert finished[0].duplicate is False
    trace_path = structured_trace_path(tmp_path / "traces", "job-fixed")
    assert trace_path.is_file()
    events = [
        json.loads(line)["event"]
        for line in trace_path.read_text(encoding="utf-8").splitlines()
    ]
    assert "job_created" in events
    assert "job_finished" in events


@pytest.mark.asyncio
async def test_worker_logs_start_and_stop(tmp_path: Path, monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("TEMPORAL_ADDRESS", "temporal.example:7233")
    monkeypatch.setenv("TEMPORAL_TRACE_DIR", str(tmp_path / "traces"))

    class FakeClientFactory:
        @staticmethod
        async def connect(address: str):
            return object()

    class FakeWorker:
        def __init__(self, client, **kwargs):
            self.client = client
            self.kwargs = kwargs

        async def run(self):
            return None

    monkeypatch.setattr(worker, "Client", FakeClientFactory)
    monkeypatch.setattr(worker, "Worker", FakeWorker)
    await worker.main()
    records = _records(caplog)
    starting = [r for r in records if r.event == "worker_starting"]
    started = [r for r in records if r.event == "worker_started"]
    stopped = [r for r in records if r.event == "worker_stopped"]
    assert starting and started and stopped
    for record in (starting[0], started[0], stopped[0]):
        assert record.details["temporal_address"] == "temporal.example:7233"
        assert record.details["task_queue"] == TASK_QUEUE
    assert started[0].outcome == "started"
    assert stopped[0].outcome == "stopped"


@pytest.mark.asyncio
async def test_worker_logs_failure(tmp_path: Path, monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("TEMPORAL_ADDRESS", "temporal.example:7233")
    monkeypatch.setenv("TEMPORAL_TRACE_DIR", str(tmp_path / "traces"))

    class FakeClientFactory:
        @staticmethod
        async def connect(address: str):
            return object()

    class FailingWorker:
        def __init__(self, client, **kwargs):
            pass

        async def run(self):
            raise RuntimeError("worker boom")

    monkeypatch.setattr(worker, "Client", FakeClientFactory)
    monkeypatch.setattr(worker, "Worker", FailingWorker)
    with pytest.raises(RuntimeError, match="worker boom"):
        await worker.main()
    failed = _records(caplog, "worker_failed")
    assert failed
    assert failed[0].outcome == "failed"
    assert failed[0].error is not None
    assert "RuntimeError: worker boom" in failed[0].error


def test_configure_logging_writes_json_lines(tmp_path: Path):
    stream = io.StringIO()
    configure_logging(
        level=logging.INFO,
        stream=stream,
        trace_dir=tmp_path,
        force=True,
    )
    try:
        log_event(
            logging.getLogger("test.structured"),
            logging.INFO,
            "test_event",
            job_id="job-1",
            tenant_id="tenant-test",
            outcome="started",
            details={"api_key": "secret", "text": "x" * 1000},
        )
    finally:
        remove_structured_handlers()
    lines = [line for line in stream.getvalue().splitlines() if line.strip()]
    assert lines
    payload = json.loads(lines[-1])
    assert payload["event"] == "test_event"
    assert payload["job_id"] == "job-1"
    assert payload["tenant_id"] == "tenant-test"
    assert payload["outcome"] == "started"
    assert payload["details"]["api_key"] == REDACTED
    assert "truncated" in payload["details"]["text"]
    trace_path = structured_trace_path(tmp_path, "job-1")
    assert trace_path.is_file()
    trace_record = json.loads(trace_path.read_text(encoding="utf-8").splitlines()[-1])
    assert trace_record["event"] == "test_event"


@pytest.mark.asyncio
async def test_activity_logging_includes_context_and_attempt(caplog, monkeypatch):
    caplog.set_level(logging.INFO)
    monkeypatch.setattr(retrieval, "run_tool", lambda *args, **kwargs: "ok")
    env = ActivityEnvironment()
    env.info = dataclasses.replace(
        env.info,
        activity_type="execute_tool",
        activity_id="act-1",
        attempt=1,
        workflow_id="job-1",
        workflow_run_id="run-1",
        workflow_type="AgentJobWorkflow",
    )
    payload = ToolInput(
        job_id="job-1",
        tenant_id="tenant-test",
        document_ids=[],
        step_number=2,
        tool_name="keyword_search",
        arguments={"query": "x"},
    )
    await env.run(execute_tool, payload)
    env.info = dataclasses.replace(env.info, attempt=2)
    await env.run(execute_tool, payload)
    records = [
        r
        for r in _records(caplog)
        if getattr(r, "activity_name", None) == "execute_tool"
    ]
    started = [r for r in records if r.event == "activity_started"]
    assert {r.attempt for r in started} == {1, 2}
    for record in records:
        assert record.activity_id == "act-1"
        assert record.job_id == "job-1"
        assert record.tenant_id == "tenant-test"
        assert record.step_number == 2
        assert record.workflow_id == "job-1"
        assert record.workflow_run_id == "run-1"
        assert record.workflow_type == "AgentJobWorkflow"


def test_extract_llm_usage_prefers_usage_metadata():
    from openviking_agent.temporal.activities import _extract_llm_usage

    message = AIMessage(
        content="ok",
        usage_metadata={
            "input_tokens": 10,
            "output_tokens": 4,
            "total_tokens": 14,
        },
        response_metadata={"model_name": "test-model"},
    )
    assert _extract_llm_usage(message) == {
        "available": True,
        "input": 10,
        "output": 4,
        "total": 14,
        "model": "test-model",
    }


def test_extract_llm_usage_falls_back_to_response_metadata():
    from openviking_agent.temporal.activities import _extract_llm_usage

    message = AIMessage(
        content="ok",
        response_metadata={
            "model_name": "test-model",
            "token_usage": {
                "prompt_tokens": 7,
                "completion_tokens": 3,
                "total_tokens": 10,
            },
        },
    )
    usage = _extract_llm_usage(message)
    assert usage["available"] is True
    assert usage["input"] == 7
    assert usage["output"] == 3
    assert usage["total"] == 10
    assert usage["model"] == "test-model"


def test_extract_llm_usage_reports_missing_usage():
    from openviking_agent.temporal.activities import _extract_llm_usage

    usage = _extract_llm_usage(AIMessage(content="ok"))
    assert usage["available"] is False
    assert usage["reason"] == "usage_metadata_missing"


@pytest.mark.asyncio
async def test_decide_next_action_logs_llm_usage(caplog, monkeypatch):
    from openviking_agent import agent
    from openviking_agent.temporal.activities import decide_next_action

    caplog.set_level(logging.INFO)
    message = AIMessage(
        content="The answer.",
        usage_metadata={
            "input_tokens": 21,
            "output_tokens": 5,
            "total_tokens": 26,
        },
        response_metadata={"model_name": "test-model"},
    )
    monkeypatch.setattr(agent, "make_model", lambda: object())
    monkeypatch.setattr(agent, "next_ai_message", lambda *args, **kwargs: message)
    env = ActivityEnvironment()
    env.info = dataclasses.replace(
        env.info,
        activity_type="decide_next_action",
        activity_id="act-usage",
        attempt=1,
        workflow_id="job-usage",
        workflow_run_id="run-usage",
        workflow_type="AgentJobWorkflow",
    )
    result = await env.run(
        decide_next_action,
        DecideInput(
            job_id="job-usage",
            tenant_id="tenant-test",
            question="q",
            document_ids=[],
            messages=[],
            step_number=0,
            max_steps=16,
            require_approval=False,
            approval_granted=False,
        ),
    )
    assert result.decision.action == ACTION_COMPLETE
    succeeded = [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "activity_succeeded"
        and getattr(record, "activity_name", None) == "decide_next_action"
    ]
    assert succeeded
    assert succeeded[-1].details["llm_usage"] == {
        "available": True,
        "input": 21,
        "output": 5,
        "total": 26,
        "model": "test-model",
    }
