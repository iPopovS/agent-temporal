"""Tests for the durable, idempotent job registry and starter CLI."""

from __future__ import annotations

import asyncio
import os
import sqlite3
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from temporalio import activity
from temporalio.client import Client
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.worker import Worker

from openviking_agent.temporal import starter
from openviking_agent.temporal.activities import (
    publish_report,
    save_draft,
    save_final_report,
)
from openviking_agent.temporal.job_registry import (
    JOB_STATUS_REGISTERED,
    JOB_STATUS_STARTED,
    IdempotencyConflictError,
    SqliteJobRegistry,
    create_job,
)
from openviking_agent.temporal.models import (
    ACTION_COMPLETE,
    STATUS_SUCCEEDED,
    TASK_QUEUE,
    DecideInput,
    Decision,
    DecisionResult,
    JobInput,
    JobResult,
    ToolInput,
    ToolResult,
)
from openviking_agent.temporal.workflows import AgentJobWorkflow


def _job(
    *,
    job_id: str | None = None,
    tenant_id: str = "tenant-a",
    idempotency_key: str = "key-1",
    question: str = "Who is the individual?",
    document_ids: list[str] | None = None,
    priority: int = 0,
    require_approval: bool = False,
    max_steps: int = 16,
    deadline_seconds: float = 30.0,
) -> JobInput:
    now = datetime.now(UTC)
    return JobInput(
        job_id=job_id or f"job-{uuid.uuid4()}",
        tenant_id=tenant_id,
        created_at=now,
        deadline_at=now + timedelta(seconds=deadline_seconds),
        priority=priority,
        idempotency_key=idempotency_key,
        document_ids=document_ids or [],
        question=question,
        require_approval=require_approval,
        max_steps=max_steps,
    )


class FakeWorkflowHandle:
    def __init__(self, workflow_id: str) -> None:
        self.id = workflow_id

    async def result(self) -> JobResult:
        return JobResult(
            job_id=self.id,
            status=STATUS_SUCCEEDED,
            steps_completed=1,
            report="answer",
        )


class FakeTemporalClient:
    """Minimal Temporal client double with workflow-ID uniqueness.

    Running workflows reject a duplicate start with
    ``WorkflowAlreadyStartedError``. Completed workflows are allowed to start a
    new run (like Temporal's default ``ALLOW_DUPLICATE`` reuse policy) so tests
    can prove that the registry status, not Temporal, prevents a restart.
    """

    def __init__(self, workflows: dict[str, JobInput] | None = None) -> None:
        self.workflows = workflows if workflows is not None else {}
        self.completed: set[str] = set()
        self.runs: dict[str, int] = {}
        self.start_calls: list[tuple[str, str, JobInput]] = []
        self.fail_next_start: Exception | None = None

    async def start_workflow(
        self,
        workflow: object,
        arg: JobInput,
        *,
        id: str,
        task_queue: str,
        **kwargs: object,
    ) -> FakeWorkflowHandle:
        self.start_calls.append((id, task_queue, arg))
        await asyncio.sleep(0)
        if self.fail_next_start is not None:
            exc = self.fail_next_start
            self.fail_next_start = None
            raise exc
        if id in self.workflows and id not in self.completed:
            raise WorkflowAlreadyStartedError(id, "AgentJobWorkflow")
        self.workflows[id] = arg
        self.runs[id] = self.runs.get(id, 0) + 1
        return FakeWorkflowHandle(id)

    def get_workflow_handle(
        self, workflow_id: str, *, result_type: type | None = None, **kwargs: object
    ) -> FakeWorkflowHandle:
        return FakeWorkflowHandle(workflow_id)


def _count_jobs(db_path: Path) -> int:
    with closing(sqlite3.connect(db_path, isolation_level=None)) as conn:
        return conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]


# ---------------------------------------------------------------------------
# Registry and creation tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_repeated_creation_returns_same_job_and_single_workflow(tmp_path):
    registry = SqliteJobRegistry(tmp_path / "jobs.db")
    client = FakeTemporalClient()
    first = _job(tenant_id="tenant-a", idempotency_key="key-1")
    second = _job(tenant_id="tenant-a", idempotency_key="key-1")
    assert second.job_id != first.job_id

    created = await create_job(client, first, registry=registry)
    repeated = await create_job(client, second, registry=registry)

    assert created.job_id == first.job_id
    assert repeated == first
    assert len(client.start_calls) == 1
    assert list(client.workflows) == [first.job_id]
    assert registry.get_status(first.job_id) == JOB_STATUS_STARTED
    assert _count_jobs(tmp_path / "jobs.db") == 1


@pytest.mark.asyncio
async def test_started_job_does_not_restart_workflow_after_completion(tmp_path):
    registry = SqliteJobRegistry(tmp_path / "jobs.db")
    client = FakeTemporalClient()
    job = _job(tenant_id="tenant-a", idempotency_key="started-key")

    first = await create_job(client, job, registry=registry)
    assert registry.get_status(first.job_id) == JOB_STATUS_STARTED
    client.completed.add(first.job_id)

    retry = _job(tenant_id="tenant-a", idempotency_key="started-key")
    second = await create_job(client, retry, registry=registry)

    assert second == first
    assert len(client.start_calls) == 1
    assert client.runs[first.job_id] == 1
    assert len(client.workflows) == 1


@pytest.mark.asyncio
async def test_same_key_different_tenants_creates_independent_jobs(tmp_path):
    registry = SqliteJobRegistry(tmp_path / "jobs.db")
    client = FakeTemporalClient()
    job_a = _job(tenant_id="tenant-a", idempotency_key="shared-key")
    job_b = _job(tenant_id="tenant-b", idempotency_key="shared-key")

    result_a = await create_job(client, job_a, registry=registry)
    result_b = await create_job(client, job_b, registry=registry)

    assert result_a.job_id == job_a.job_id
    assert result_b.job_id == job_b.job_id
    assert result_a.job_id != result_b.job_id
    assert set(client.workflows) == {job_a.job_id, job_b.job_id}
    assert _count_jobs(tmp_path / "jobs.db") == 2


def test_concurrent_registration_creates_one_job(tmp_path):
    registry = SqliteJobRegistry(tmp_path / "jobs.db")
    jobs = [
        _job(tenant_id="tenant-a", idempotency_key="concurrent-key")
        for _ in range(8)
    ]

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(registry.register, jobs))

    assert len({registration.job.job_id for registration in results}) == 1
    assert sum(1 for registration in results if not registration.duplicate) == 1
    assert _count_jobs(tmp_path / "jobs.db") == 1


@pytest.mark.asyncio
async def test_concurrent_creation_starts_one_workflow(tmp_path):
    registry = SqliteJobRegistry(tmp_path / "jobs.db")
    client = FakeTemporalClient()
    jobs = [
        _job(tenant_id="tenant-a", idempotency_key="concurrent-key")
        for _ in range(8)
    ]

    results = await asyncio.gather(
        *(create_job(client, job, registry=registry) for job in jobs)
    )

    assert len({job.job_id for job in results}) == 1
    assert len(client.workflows) == 1
    assert _count_jobs(tmp_path / "jobs.db") == 1


@pytest.mark.asyncio
async def test_retry_recovers_when_workflow_start_fails(tmp_path):
    registry = SqliteJobRegistry(tmp_path / "jobs.db")
    client = FakeTemporalClient()
    client.fail_next_start = ConnectionError("temporal unavailable")
    job = _job(tenant_id="tenant-a", idempotency_key="recover-key")

    with pytest.raises(ConnectionError):
        await create_job(client, job, registry=registry)

    assert registry.get_status(job.job_id) == JOB_STATUS_REGISTERED
    assert client.workflows == {}

    retry = _job(tenant_id="tenant-a", idempotency_key="recover-key")
    recovered = await create_job(client, retry, registry=registry)

    assert recovered == job
    assert list(client.workflows) == [job.job_id]
    assert len(client.start_calls) == 2
    assert registry.get_status(job.job_id) == JOB_STATUS_STARTED
    assert _count_jobs(tmp_path / "jobs.db") == 1


@pytest.mark.asyncio
async def test_retry_recovers_when_mark_started_fails(tmp_path, monkeypatch):
    registry = SqliteJobRegistry(tmp_path / "jobs.db")
    client = FakeTemporalClient()
    job = _job(tenant_id="tenant-a", idempotency_key="mark-fail-key")

    original_mark_started = registry.mark_started
    calls = {"n": 0}

    def failing_mark_started(job_id: str) -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("registry write failed")
        original_mark_started(job_id)

    monkeypatch.setattr(registry, "mark_started", failing_mark_started)

    with pytest.raises(RuntimeError):
        await create_job(client, job, registry=registry)

    assert registry.get_status(job.job_id) == JOB_STATUS_REGISTERED
    assert list(client.workflows) == [job.job_id]
    assert len(client.start_calls) == 1

    retry = _job(tenant_id="tenant-a", idempotency_key="mark-fail-key")
    recovered = await create_job(client, retry, registry=registry)

    assert recovered == job
    assert len(client.workflows) == 1
    assert len(client.start_calls) == 2
    assert registry.get_status(job.job_id) == JOB_STATUS_STARTED
    assert _count_jobs(tmp_path / "jobs.db") == 1


def test_register_falls_back_to_existing_on_integrity_error(tmp_path, monkeypatch):
    registry = SqliteJobRegistry(tmp_path / "jobs.db")
    first = _job(tenant_id="tenant-a", idempotency_key="key-1")
    registry.register(first)

    original_select = registry._select
    calls = {"n": 0}

    def racing_select(conn, tenant_id, idempotency_key):
        calls["n"] += 1
        if calls["n"] == 1:
            return None
        return original_select(conn, tenant_id, idempotency_key)

    monkeypatch.setattr(registry, "_select", racing_select)
    second = _job(tenant_id="tenant-a", idempotency_key="key-1")
    registration = registry.register(second)

    assert registration.duplicate is True
    assert registration.job.job_id == first.job_id
    assert registration.status == JOB_STATUS_REGISTERED
    assert calls["n"] == 2


def test_registry_enforces_unique_constraints(tmp_path):
    registry = SqliteJobRegistry(tmp_path / "jobs.db")
    job = _job(tenant_id="tenant-a", idempotency_key="key-1")
    registry.register(job)

    insert_sql = (
        "INSERT INTO jobs (tenant_id, idempotency_key, job_id, status, "
        "created_at, deadline_at, priority, document_ids, question, "
        "require_approval, max_steps) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )
    with closing(sqlite3.connect(tmp_path / "jobs.db", isolation_level=None)) as conn:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                insert_sql,
                (
                    "tenant-a",
                    "key-1",
                    "job-other",
                    JOB_STATUS_REGISTERED,
                    job.created_at.isoformat(),
                    job.deadline_at.isoformat(),
                    0,
                    "[]",
                    "q",
                    0,
                    16,
                ),
            )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                insert_sql,
                (
                    "tenant-b",
                    "key-2",
                    job.job_id,
                    JOB_STATUS_REGISTERED,
                    job.created_at.isoformat(),
                    job.deadline_at.isoformat(),
                    0,
                    "[]",
                    "q",
                    0,
                    16,
                ),
            )


@pytest.mark.asyncio
async def test_idempotency_key_payload_conflict_is_rejected(tmp_path):
    registry = SqliteJobRegistry(tmp_path / "jobs.db")
    client = FakeTemporalClient()
    job = _job(tenant_id="tenant-a", idempotency_key="key-1", question="first?")
    first = await create_job(client, job, registry=registry)

    conflicting = _job(
        tenant_id="tenant-a",
        idempotency_key="key-1",
        question="second?",
        document_ids=["doc-9"],
        priority=5,
    )
    with pytest.raises(IdempotencyConflictError) as exc_info:
        await create_job(client, conflicting, registry=registry)

    assert set(exc_info.value.fields) == {"question", "document_ids", "priority"}
    assert exc_info.value.job_id == first.job_id
    assert len(client.start_calls) == 1
    assert len(client.workflows) == 1
    assert _count_jobs(tmp_path / "jobs.db") == 1


@pytest.mark.asyncio
async def test_retry_with_same_payload_but_new_metadata_is_accepted(tmp_path):
    registry = SqliteJobRegistry(tmp_path / "jobs.db")
    client = FakeTemporalClient()
    job = _job(
        tenant_id="tenant-a",
        idempotency_key="key-1",
        document_ids=["doc-1", "doc-2"],
    )
    first = await create_job(client, job, registry=registry)

    retry = _job(
        tenant_id="tenant-a",
        idempotency_key="key-1",
        document_ids=["doc-2", "doc-1"],
    )
    second = await create_job(client, retry, registry=registry)

    assert second == first
    assert len(client.start_calls) == 1


# ---------------------------------------------------------------------------
# Starter CLI tests
# ---------------------------------------------------------------------------


def test_parse_args_accepts_idempotency_key():
    args = starter._parse_args(
        ["Who?", "--tenant", "tenant-a", "--idempotency-key", "request-123"]
    )
    assert args.tenant == "tenant-a"
    assert args.idempotency_key == "request-123"


@pytest.mark.asyncio
async def test_starter_cli_uses_explicit_idempotency_key(tmp_path, monkeypatch):
    monkeypatch.setenv("JOBS_DB", str(tmp_path / "jobs.db"))
    shared_workflows: dict[str, JobInput] = {}
    clients: list[FakeTemporalClient] = []

    class FakeClientFactory:
        @staticmethod
        async def connect(address: str) -> FakeTemporalClient:
            client = FakeTemporalClient(shared_workflows)
            clients.append(client)
            return client

    monkeypatch.setattr(starter, "Client", FakeClientFactory)

    argv = [
        "Who is the individual?",
        "--tenant",
        "tenant-a",
        "--idempotency-key",
        "request-123",
    ]
    assert await starter.main(argv) == 0
    assert await starter.main(argv) == 0

    assert len(clients) == 2
    assert len(clients[0].start_calls) == 1
    assert clients[1].start_calls == []
    workflow_id, task_queue, job_input = clients[0].start_calls[0]
    assert task_queue == TASK_QUEUE
    assert workflow_id == job_input.job_id
    assert job_input.tenant_id == "tenant-a"
    assert job_input.idempotency_key == "request-123"
    assert list(shared_workflows) == [workflow_id]

    registry = SqliteJobRegistry(tmp_path / "jobs.db")
    stored = registry.get("tenant-a", "request-123")
    assert stored is not None
    assert stored.job_id == workflow_id
    assert registry.get_status(workflow_id) == JOB_STATUS_STARTED


@pytest.mark.asyncio
async def test_starter_cli_defaults_idempotency_key_to_tenant_and_job_id(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("JOBS_DB", str(tmp_path / "jobs.db"))
    clients: list[FakeTemporalClient] = []

    class FakeClientFactory:
        @staticmethod
        async def connect(address: str) -> FakeTemporalClient:
            client = FakeTemporalClient()
            clients.append(client)
            return client

    monkeypatch.setattr(starter, "Client", FakeClientFactory)

    code = await starter.main(["Who?", "--tenant", "tenant-a", "--job-id", "job-fixed"])
    assert code == 0
    _, _, job_input = clients[0].start_calls[0]
    assert job_input.job_id == "job-fixed"
    assert job_input.idempotency_key == "tenant-a:job-fixed"


@pytest.mark.asyncio
async def test_starter_cli_rejects_idempotency_conflict(tmp_path, monkeypatch):
    monkeypatch.setenv("JOBS_DB", str(tmp_path / "jobs.db"))
    shared_workflows: dict[str, JobInput] = {}
    clients: list[FakeTemporalClient] = []

    class FakeClientFactory:
        @staticmethod
        async def connect(address: str) -> FakeTemporalClient:
            client = FakeTemporalClient(shared_workflows)
            clients.append(client)
            return client

    monkeypatch.setattr(starter, "Client", FakeClientFactory)

    base = ["--tenant", "tenant-a", "--idempotency-key", "request-123"]
    assert await starter.main(["First question?", *base]) == 0
    with pytest.raises(SystemExit) as exc_info:
        await starter.main(["Different question?", *base])

    assert "idempotency key" in str(exc_info.value)
    assert len(shared_workflows) == 1
    assert clients[1].start_calls == []


# ---------------------------------------------------------------------------
# Integration test against the Temporal dev server
# ---------------------------------------------------------------------------


@activity.defn(name="decide_next_action")
async def _fake_decide_next_action(input: DecideInput) -> DecisionResult:
    return DecisionResult(
        decision=Decision(action=ACTION_COMPLETE, report="done"),
        ai_message=None,
    )


@activity.defn(name="execute_tool")
async def _fake_execute_tool(input: ToolInput) -> ToolResult:
    return ToolResult(tool_name=input.tool_name, content="ok")


@pytest.mark.asyncio
async def test_create_job_against_temporal_is_idempotent(tmp_path, monkeypatch):
    monkeypatch.setenv("REPORTS_DIR", str(tmp_path / "reports"))
    monkeypatch.setenv("PUBLICATIONS_DB", str(tmp_path / "reports" / "publications.db"))
    monkeypatch.setenv("PUBLICATIONS_DIR", str(tmp_path / "reports" / "publications"))
    monkeypatch.setenv("JOBS_DB", str(tmp_path / "jobs.db"))

    address = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
    client = await Client.connect(address)
    registry = SqliteJobRegistry(tmp_path / "jobs.db")
    task_queue = f"test-job-registry-{uuid.uuid4().hex[:8]}"
    job = _job(tenant_id="tenant-a", idempotency_key="temporal-key")

    original_mark_started = registry.mark_started
    calls = {"n": 0}

    def failing_mark_started(job_id: str) -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("simulated crash before mark_started")
        original_mark_started(job_id)

    monkeypatch.setattr(registry, "mark_started", failing_mark_started)

    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow],
        activities=[
            _fake_decide_next_action,
            _fake_execute_tool,
            save_draft,
            save_final_report,
            publish_report,
        ],
    ):
        with pytest.raises(RuntimeError):
            await create_job(client, job, registry=registry, task_queue=task_queue)

        # The Workflow is running; the retry sees REGISTERED and hits the real
        # WorkflowAlreadyStartedError, which is treated as already started.
        second = await create_job(
            client,
            _job(tenant_id="tenant-a", idempotency_key="temporal-key"),
            registry=registry,
            task_queue=task_queue,
        )
        handle = client.get_workflow_handle(job.job_id, result_type=JobResult)
        result = await asyncio.wait_for(handle.result(), timeout=30)

    assert second.job_id == job.job_id
    assert result.status == STATUS_SUCCEEDED
    assert result.report == "done"
    assert registry.get_status(job.job_id) == JOB_STATUS_STARTED

    # After completion, a repeated creation sees STARTED and does not call
    # start_workflow again.
    third = await create_job(
        client,
        _job(tenant_id="tenant-a", idempotency_key="temporal-key"),
        registry=registry,
        task_queue=task_queue,
    )
    assert third.job_id == job.job_id
