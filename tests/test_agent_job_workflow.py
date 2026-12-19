"""Tests for the Temporal agent-job workflow and its Activities.

Workflow tests run against the existing Temporal dev server (``TEMPORAL_ADDRESS``
or ``localhost:7233``) with a unique task queue per test. Real-time timers are
used with short deadlines so the suite stays fast.
"""

from __future__ import annotations

import asyncio
import os
import sqlite3
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import url2pathname

import pytest
from temporalio import activity
from temporalio.client import Client
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment
from temporalio.worker import Worker

from openviking_agent.temporal.activities import (
    ai_message_to_decision,
    execute_tool,
    publish_report,
    save_draft,
    save_final_report,
)
from openviking_agent.temporal.models import (
    ACTION_CALL_TOOL,
    ACTION_COMPLETE,
    ACTION_REQUEST_APPROVAL,
    DECISION_APPROVED,
    DECISION_REJECTED,
    ERROR_APPROVAL_REJECTED,
    ERROR_DEADLINE_EXPIRED,
    ERROR_STEP_LIMIT,
    EVENT_APPROVAL_RESPONSE,
    STATUS_FAILED,
    STATUS_RUNNING,
    STATUS_SUCCEEDED,
    STATUS_TIMED_OUT,
    STATUS_WAITING_EVENT,
    ApprovalEvent,
    DecideInput,
    Decision,
    DecisionResult,
    DraftInput,
    JobInput,
    JobState,
    MessageRecord,
    PublishInput,
    ReportInput,
    ToolInput,
    ToolResult,
)
from openviking_agent.temporal.storage import SqlitePublicationStore
from openviking_agent.temporal.workflows import AgentJobWorkflow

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
    return ToolResult(tool_name=input.tool_name, content=f"result for {input.tool_name}")


@pytest.fixture(autouse=True)
def _clear_scripts():
    _SCRIPTS.clear()
    _TOOL_RESULTS.clear()
    yield
    _SCRIPTS.clear()
    _TOOL_RESULTS.clear()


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


def _uri_to_path(uri: str) -> Path:
    return Path(url2pathname(urlparse(uri).path))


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


def _approval_decision(job_id: str, draft: str, step: int = 0) -> DecisionResult:
    return DecisionResult(
        decision=Decision(
            action=ACTION_REQUEST_APPROVAL,
            draft_id=f"{job_id}:draft:{step}",
            report=draft,
        ),
        ai_message=MessageRecord(role="ai", content=draft),
    )


@asynccontextmanager
async def _workflow_handle(client: Client, job: JobInput, *, activities=None):
    task_queue = f"test-agent-jobs-{uuid.uuid4().hex[:8]}"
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


async def _wait_for_status(handle, status: str, timeout: float = 10.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        state = await handle.query(AgentJobWorkflow.get_state)
        if state.status == status:
            return state
        if loop.time() >= deadline:
            raise AssertionError(
                f"workflow did not reach {status}; last status={state.status}"
            )
        await asyncio.sleep(0.05)


# ---------------------------------------------------------------------------
# Workflow tests (against the existing Temporal dev server)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_happy_path_calls_tool_then_completes(temporal_address, storage_env):
    client = await Client.connect(temporal_address)
    job = _job()
    _SCRIPTS[job.job_id] = [
        _tool_decision("keyword_search", {"query": "ozempic"}, "call-1"),
        _complete_decision("The answer."),
    ]

    async with _workflow_handle(client, job) as handle:
        result = await asyncio.wait_for(handle.result(), timeout=30)

    assert result.status == STATUS_SUCCEEDED
    assert result.report == "The answer."
    assert result.steps_completed == 2
    assert result.report_uri is not None
    assert _uri_to_path(result.report_uri).read_text(encoding="utf-8") == "The answer."
    assert result.publication is not None
    assert result.publication.idempotency_key == f"{job.job_id}:publish:final"
    assert result.publication.duplicate is False
    assert _uri_to_path(result.publication.uri).is_file()


@pytest.mark.asyncio
async def test_deadline_already_expired(temporal_address, storage_env):
    client = await Client.connect(temporal_address)
    job = _job(deadline_seconds=-1)

    async with _workflow_handle(client, job) as handle:
        result = await asyncio.wait_for(handle.result(), timeout=30)

    assert result.status == STATUS_TIMED_OUT
    assert result.error == ERROR_DEADLINE_EXPIRED
    assert result.steps_completed == 0
    assert result.publication is None


@pytest.mark.asyncio
async def test_approval_timeout(temporal_address, storage_env):
    client = await Client.connect(temporal_address)
    job = _job(deadline_seconds=1.5, require_approval=True)
    _SCRIPTS[job.job_id] = [_approval_decision(job.job_id, "Draft")]

    async with _workflow_handle(client, job) as handle:
        result = await asyncio.wait_for(handle.result(), timeout=15)

    assert result.status == STATUS_TIMED_OUT
    assert result.error == ERROR_DEADLINE_EXPIRED
    assert result.draft_id == f"{job.job_id}:draft:0"
    assert result.draft_uri is not None
    assert _uri_to_path(result.draft_uri).read_text(encoding="utf-8") == "Draft"


@pytest.mark.asyncio
async def test_approval_approved_continues(temporal_address, storage_env):
    client = await Client.connect(temporal_address)
    job = _job(deadline_seconds=30, require_approval=True)
    _SCRIPTS[job.job_id] = [_approval_decision(job.job_id, "Draft")]

    async with _workflow_handle(client, job) as handle:
        state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
        assert state.approval_id == f"{job.job_id}:approval:0"

        wrong = await handle.execute_update(
            AgentJobWorkflow.submit_event,
            ApprovalEvent(
                event_id="event-wrong",
                job_id=job.job_id,
                event_type=EVENT_APPROVAL_RESPONSE,
                approval_id="not-the-approval-id",
                decision=DECISION_APPROVED,
            ),
        )
        assert wrong.accepted is False
        assert wrong.reason == "approval_id_mismatch"

        ack = await handle.execute_update(
            AgentJobWorkflow.submit_event,
            ApprovalEvent(
                event_id="event-1",
                job_id=job.job_id,
                event_type=EVENT_APPROVAL_RESPONSE,
                approval_id=state.approval_id,
                decision=DECISION_APPROVED,
            ),
        )
        assert ack.accepted is True

        duplicate = await handle.execute_update(
            AgentJobWorkflow.submit_event,
            ApprovalEvent(
                event_id="event-1",
                job_id=job.job_id,
                event_type=EVENT_APPROVAL_RESPONSE,
                approval_id=state.approval_id,
                decision=DECISION_APPROVED,
            ),
        )
        assert duplicate.accepted is False
        assert duplicate.reason == "duplicate_event"

        result = await asyncio.wait_for(handle.result(), timeout=30)

    assert result.status == STATUS_SUCCEEDED
    assert result.report == "Draft"
    assert result.publication is not None
    assert result.publication.duplicate is False


@pytest.mark.asyncio
async def test_approval_rejected_fails(temporal_address, storage_env):
    client = await Client.connect(temporal_address)
    job = _job(deadline_seconds=30, require_approval=True)
    _SCRIPTS[job.job_id] = [_approval_decision(job.job_id, "Draft")]

    async with _workflow_handle(client, job) as handle:
        state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
        ack = await handle.execute_update(
            AgentJobWorkflow.submit_event,
            ApprovalEvent(
                event_id="event-reject",
                job_id=job.job_id,
                event_type=EVENT_APPROVAL_RESPONSE,
                approval_id=state.approval_id,
                decision=DECISION_REJECTED,
                reason="needs more evidence",
            ),
        )
        assert ack.accepted is True
        result = await asyncio.wait_for(handle.result(), timeout=30)

    assert result.status == STATUS_FAILED
    assert result.error == ERROR_APPROVAL_REJECTED
    assert result.rejection_reason == "needs more evidence"
    assert result.draft_id == f"{job.job_id}:draft:0"
    assert result.draft_uri is not None
    assert _uri_to_path(result.draft_uri).read_text(encoding="utf-8") == "Draft"
    assert result.publication is None


@pytest.mark.asyncio
async def test_step_limit_fails(temporal_address, storage_env):
    client = await Client.connect(temporal_address)
    job = _job(max_steps=2)
    _SCRIPTS[job.job_id] = [
        _tool_decision("keyword_search", {"query": "a"}, "call-1"),
        _tool_decision("keyword_search", {"query": "b"}, "call-2"),
    ]

    async with _workflow_handle(client, job) as handle:
        result = await asyncio.wait_for(handle.result(), timeout=30)

    assert result.status == STATUS_FAILED
    assert result.error == ERROR_STEP_LIMIT
    assert result.steps_completed == 2


@pytest.mark.asyncio
async def test_non_retryable_activity_error_fails(temporal_address, storage_env):
    client = await Client.connect(temporal_address)
    job = _job()
    # No scripted decision: the fake raises a non-retryable ApplicationError.

    async with _workflow_handle(client, job) as handle:
        result = await asyncio.wait_for(handle.result(), timeout=30)

    assert result.status == STATUS_FAILED
    assert result.error is not None
    assert result.error.startswith("activity_failed:")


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


def test_submit_event_validation_direct():
    event = ApprovalEvent(
        event_id="e1",
        job_id="job-1",
        event_type=EVENT_APPROVAL_RESPONSE,
        approval_id="job-1:approval:0",
        decision=DECISION_APPROVED,
    )

    running = _workflow_with_state(STATUS_RUNNING)
    ack = running.submit_event(event)
    assert ack.accepted is False
    assert ack.reason == "not_waiting_for_approval"

    terminal = _workflow_with_state(STATUS_SUCCEEDED)
    ack = terminal.submit_event(event)
    assert ack.accepted is False
    assert ack.reason == "job_terminal"

    waiting = _workflow_with_state(STATUS_WAITING_EVENT)
    ack = waiting.submit_event(event)
    assert ack.accepted is True
    duplicate = waiting.submit_event(event)
    assert duplicate.accepted is False
    assert duplicate.reason == "duplicate_event"


# ---------------------------------------------------------------------------
# Activity tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_publish_report_is_idempotent(storage_env):
    env = ActivityEnvironment()
    payload = PublishInput(
        job_id="job-1",
        tenant_id="tenant-test",
        report_uri="file:///tmp/final.md",
        idempotency_key="job-1:publish:final",
    )

    first = await env.run(publish_report, payload)
    second = await env.run(publish_report, payload)

    assert first.duplicate is False
    assert second.duplicate is True
    assert first.publication_id == second.publication_id
    assert _uri_to_path(first.uri).is_file()

    # A fresh store instance (simulated worker restart) still deduplicates.
    store = SqlitePublicationStore(
        storage_env / "publications.db", storage_env / "publications"
    )
    third = store.publish(
        "job-1", "tenant-test", "file:///tmp/final.md", "job-1:publish:final"
    )
    assert third.duplicate is True
    assert third.publication_id == first.publication_id

    with sqlite3.connect(storage_env / "publications.db") as conn:
        count = conn.execute("SELECT COUNT(*) FROM publications").fetchone()[0]
    assert count == 1


@pytest.mark.asyncio
async def test_save_draft_and_final_report(storage_env):
    env = ActivityEnvironment()

    draft = await env.run(
        save_draft,
        DraftInput(
            job_id="job-1",
            tenant_id="tenant-test",
            draft_id="draft-1",
            content="draft text",
        ),
    )
    assert _uri_to_path(draft.uri).read_text(encoding="utf-8") == "draft text"

    report = await env.run(
        save_final_report,
        ReportInput(
            job_id="job-1",
            tenant_id="tenant-test",
            report="final text",
            step_number=1,
        ),
    )
    assert _uri_to_path(report.uri).read_text(encoding="utf-8") == "final text"


@pytest.mark.asyncio
async def test_execute_tool_unknown_tool_is_non_retryable():
    env = ActivityEnvironment()
    with pytest.raises(ApplicationError) as exc_info:
        await env.run(
            execute_tool,
            ToolInput(
                job_id="job-1",
                tenant_id="tenant-test",
                document_ids=[],
                step_number=0,
                tool_name="not_a_tool",
                arguments={},
            ),
        )
    assert exc_info.value.non_retryable is True


def test_ai_message_to_decision_mapping():
    from langchain_core.messages import AIMessage

    tool_msg = AIMessage(
        content="",
        tool_calls=[{"name": "keyword_search", "args": {"query": "x"}, "id": "c1"}],
    )
    decision = ai_message_to_decision(
        tool_msg,
        job_id="j",
        step_number=0,
        require_approval=False,
        approval_granted=False,
    )
    assert decision.action == ACTION_CALL_TOOL
    assert decision.tool_name == "keyword_search"
    assert decision.arguments == {"query": "x"}

    approval_msg = AIMessage(
        content="",
        tool_calls=[{"name": "request_approval", "args": {"draft": "d"}, "id": "c2"}],
    )
    decision = ai_message_to_decision(
        approval_msg,
        job_id="j",
        step_number=1,
        require_approval=False,
        approval_granted=False,
    )
    assert decision.action == ACTION_REQUEST_APPROVAL
    assert decision.report == "d"
    assert decision.draft_id == "j:draft:1"

    final_msg = AIMessage(content="answer")
    decision = ai_message_to_decision(
        final_msg,
        job_id="j",
        step_number=2,
        require_approval=True,
        approval_granted=False,
    )
    assert decision.action == ACTION_REQUEST_APPROVAL
    assert decision.report == "answer"

    decision = ai_message_to_decision(
        final_msg,
        job_id="j",
        step_number=2,
        require_approval=False,
        approval_granted=False,
    )
    assert decision.action == ACTION_COMPLETE
    assert decision.report == "answer"


def test_document_in_scope_matches_opaque_ids():
    from openviking_agent.keyword_index import document_in_scope

    uri = "viking://resources/multihoprag/health/doc-0066_ozempic/article.md"
    assert document_in_scope(uri, None) is True
    assert document_in_scope(uri, []) is True
    assert document_in_scope(uri, ["doc-0066"]) is True
    assert document_in_scope(uri, ["doc-0066_ozempic"]) is True
    assert document_in_scope(uri, ["doc-0001"]) is False


def test_keyword_search_filters_by_document_ids(tmp_path: Path):
    from openviking_agent.keyword_index import build_index

    root = tmp_path / "multihoprag"
    articles = [
        (
            "health",
            "doc-0066_ozempic",
            (
                "# Ozempic\n\n*FOX | 2023-10-07 | health*\n\n"
                "Ozempic linked to stomach paralysis.\n"
            ),
        ),
        (
            "technology",
            "doc-0002_apple",
            (
                "# Apple\n\n*Verge | 2023-10-02 | technology*\n\n"
                "Apple defended the Google search deal.\n"
            ),
        ),
    ]
    for category, name, text in articles:
        path = root / category / name / "article.md"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    index = build_index(root)
    hits = index.search("ozempic apple", k=10, document_ids=["doc-0066"])
    assert [hit.uri for hit in hits] == [
        "viking://resources/multihoprag/health/doc-0066_ozempic/article.md"
    ]


def test_run_tool_enforces_document_scope(monkeypatch):
    from openviking_agent.temporal import retrieval

    class FakeReadTool:
        name = "read_file"

        def invoke(self, arguments):
            return f"read {arguments['uri']}"

    monkeypatch.setattr(
        retrieval, "get_tool_registry", lambda: {"read_file": FakeReadTool()}
    )
    scope = retrieval.AccessScope(tenant_id="tenant-test", document_ids=("doc-0066",))

    allowed = retrieval.run_tool(
        "read_file",
        {"uri": "viking://resources/multihoprag/health/doc-0066_ozempic/article.md"},
        scope,
    )
    assert allowed.startswith("read ")

    denied = retrieval.run_tool(
        "read_file",
        {"uri": "viking://resources/multihoprag/technology/doc-0002_apple/article.md"},
        scope,
    )
    assert denied.startswith("Access denied:")


def test_run_tool_filters_browse_output(monkeypatch):
    from openviking_agent.temporal import retrieval

    class FakeBrowseTool:
        name = "browse"

        def invoke(self, arguments):
            return (
                "2 entries under viking://resources/multihoprag:\n"
                "viking://resources/multihoprag/health/doc-0066_ozempic/article.md\n"
                "viking://resources/multihoprag/technology/doc-0002_apple/article.md"
            )

    monkeypatch.setattr(
        retrieval, "get_tool_registry", lambda: {"browse": FakeBrowseTool()}
    )
    scope = retrieval.AccessScope(tenant_id="tenant-test", document_ids=("doc-0066",))
    text = retrieval.run_tool("browse", {"uri": "viking://resources/multihoprag"}, scope)
    assert "doc-0066" in text
    assert "doc-0002" not in text


@pytest.mark.asyncio
async def test_decide_next_action_approval_granted_short_circuits():
    from openviking_agent.temporal.activities import decide_next_action

    env = ActivityEnvironment()
    result = await env.run(
        decide_next_action,
        DecideInput(
            job_id="job-1",
            tenant_id="tenant-test",
            question="q",
            document_ids=[],
            messages=[],
            step_number=1,
            max_steps=16,
            require_approval=True,
            approval_granted=True,
            pending_draft="Approved draft",
        ),
    )
    assert result.decision.action == ACTION_COMPLETE
    assert result.decision.report == "Approved draft"
    assert result.ai_message is None


def test_next_ai_message_forced_finalize_skips_tools():
    from langchain_core.messages import AIMessage, HumanMessage

    from openviking_agent.agent import FINALIZE_PROMPT, next_ai_message

    class FakeModel:
        def __init__(self):
            self.prompts = []

        def bind_tools(self, tools):
            return self

        def invoke(self, messages):
            self.prompts.append(messages)
            return AIMessage(content="ok")

    model = FakeModel()
    result = next_ai_message(
        [HumanMessage(content="q")], model, [], force_finalize=True
    )
    assert result.content == "ok"
    assert any(
        getattr(message, "content", "") == FINALIZE_PROMPT
        for message in model.prompts[0]
    )
