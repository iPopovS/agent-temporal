"""Tests for deterministic job creation, CLI create/status, and publication idempotency.

All storage paths are isolated under ``tmp_path``. Integration tests use the
existing Temporal dev server (``TEMPORAL_ADDRESS`` or ``localhost:7233``) with
a unique task queue per test.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import url2pathname

import pytest
from temporalio import activity
from temporalio.client import Client
from temporalio.worker import Worker

from openviking_agent.temporal import starter
from openviking_agent.temporal.activities import (
    publish_report,
    save_draft,
    save_final_report,
)
from openviking_agent.temporal.job_creation import (
    MEMO_CREATED_AT,
    MEMO_DEADLINE_AT,
    MEMO_IDEMPOTENCY_KEY,
    MEMO_JOB_ID,
    MEMO_MAX_STEPS,
    MEMO_PAYLOAD_FINGERPRINT,
    MEMO_PRIORITY,
    MEMO_REQUIRE_APPROVAL,
    MEMO_TENANT_ID,
    IdempotencyConflictError,
    create_job,
    job_id_for,
    job_memo,
    request_fingerprint,
)
from openviking_agent.temporal.models import (
    ACTION_COMPLETE,
    STATUS_SUCCEEDED,
    DecideInput,
    Decision,
    DecisionResult,
    JobResult,
    JobStateView,
    ToolInput,
    ToolResult,
)
from openviking_agent.temporal.scheduler import (
    SchedulerConfig,
    SchedulerWorkflow,
    ensure_scheduler,
)
from openviking_agent.temporal.storage import (
    SqlitePublicationStore,
    prepare_storage_paths,
)
from openviking_agent.temporal.workflows import AgentJobWorkflow

_GATES: dict[str, asyncio.Event] = {}


def _now() -> datetime:
    return datetime(2026, 1, 1, tzinfo=UTC)


def _job(
    *,
    tenant_id: str = "tenant-a",
    idempotency_key: str = "key-1",
    question: str = "Who is the individual?",
    now: datetime | None = None,
    deadline_seconds: int = 600,
    priority: int = 0,
    max_steps: int = 16,
    require_approval: bool = False,
    document_ids: list[str] | None = None,
):
    return starter.build_job_input(
        question=question,
        tenant=tenant_id,
        idempotency_key=idempotency_key,
        deadline_seconds=deadline_seconds,
        priority=priority,
        max_steps=max_steps,
        require_approval=require_approval,
        document_ids=document_ids,
        now=now or datetime.now(UTC),
    )


@activity.defn(name="decide_next_action")
async def _gated_complete_decide(input: DecideInput) -> DecisionResult:
    gate = _GATES.get(input.job_id)
    if gate is not None:
        await gate.wait()
    return DecisionResult(
        decision=Decision(action=ACTION_COMPLETE, report="done"),
        ai_message=None,
    )


@activity.defn(name="execute_tool")
async def _unused_execute_tool(input: ToolInput) -> ToolResult:
    return ToolResult(tool_name=input.tool_name, content="ok")


def _activities():
    return [
        _gated_complete_decide,
        _unused_execute_tool,
        save_draft,
        save_final_report,
        publish_report,
    ]


def _uri_to_path(uri: str) -> Path:
    return Path(url2pathname(urlparse(uri).path))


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


def test_job_id_is_deterministic_and_scoped():
    first = _job(tenant_id="tenant-a", idempotency_key="key-1")
    retry = _job(
        tenant_id="tenant-a",
        idempotency_key="key-1",
        now=_now() + timedelta(hours=3),
    )
    other_tenant = _job(tenant_id="tenant-b", idempotency_key="key-1")
    other_key = _job(tenant_id="tenant-a", idempotency_key="key-2")

    assert first.job_id == retry.job_id
    assert first.job_id == job_id_for("tenant-a", "key-1")
    assert first.job_id.startswith("job-")
    assert len(first.job_id) <= 40
    assert other_tenant.job_id != first.job_id
    assert other_key.job_id != first.job_id
    assert other_tenant.job_id == job_id_for("tenant-b", "key-1")


def test_request_fingerprint_excludes_generated_metadata():
    base = _job(
        question="Same?",
        document_ids=["doc-1", "doc-2"],
        priority=3,
        max_steps=7,
        require_approval=True,
    )
    retry = _job(
        question="Same?",
        document_ids=["doc-2", "doc-1"],
        priority=3,
        max_steps=7,
        require_approval=True,
        now=_now() + timedelta(days=1),
        deadline_seconds=600,
    )
    assert request_fingerprint(base) == request_fingerprint(retry)

    variants = [
        _job(
            question="Different?",
            document_ids=["doc-1", "doc-2"],
            priority=3,
            max_steps=7,
            require_approval=True,
        ),
        _job(
            question="Same?",
            document_ids=["doc-1"],
            priority=3,
            max_steps=7,
            require_approval=True,
        ),
        _job(
            question="Same?",
            document_ids=["doc-1", "doc-2"],
            priority=4,
            max_steps=7,
            require_approval=True,
        ),
        _job(
            question="Same?",
            document_ids=["doc-1", "doc-2"],
            priority=3,
            max_steps=7,
            require_approval=True,
            deadline_seconds=900,
        ),
    ]
    for variant in variants:
        assert request_fingerprint(base) != request_fingerprint(variant)


def test_job_memo_preserves_accepted_job_fields():
    job = _job(
        tenant_id="tenant-a",
        idempotency_key="key-1",
        priority=5,
        max_steps=9,
        require_approval=True,
    )
    memo = job_memo(job)
    assert memo[MEMO_JOB_ID] == job.job_id
    assert memo[MEMO_TENANT_ID] == job.tenant_id
    assert memo[MEMO_IDEMPOTENCY_KEY] == job.idempotency_key
    assert memo[MEMO_CREATED_AT] == job.created_at.isoformat()
    assert memo[MEMO_DEADLINE_AT] == job.deadline_at.isoformat()
    assert memo[MEMO_PRIORITY] == job.priority
    assert memo[MEMO_MAX_STEPS] == job.max_steps
    assert memo[MEMO_REQUIRE_APPROVAL] is True
    assert memo[MEMO_PAYLOAD_FINGERPRINT] == request_fingerprint(job)


def test_build_job_input_validates_job_id():
    derived = job_id_for("tenant-a", "key-1")
    job = starter.build_job_input(
        question="Q?",
        tenant="tenant-a",
        idempotency_key="key-1",
        job_id=derived,
    )
    assert job.job_id == derived
    with pytest.raises(ValueError, match="does not match"):
        starter.build_job_input(
            question="Q?",
            tenant="tenant-a",
            idempotency_key="key-1",
            job_id="job-custom",
        )


def test_parse_args_supports_create_status_and_legacy_run():
    create = starter._parse_args(
        [
            "create",
            "Who",
            "is",
            "it?",
            "--tenant",
            "tenant-a",
            "--idempotency-key",
            "k",
        ]
    )
    assert create.operation == "create"
    assert create.question == ["Who", "is", "it?"]
    assert create.tenant == "tenant-a"
    assert create.idempotency_key == "k"
    assert create.deadline_seconds == 600
    assert create.priority == 0
    assert create.max_steps == 16
    assert create.require_approval is False
    assert create.document_id == []

    status = starter._parse_args(["status", "job-123"])
    assert status.operation == "status"
    assert status.job_id == "job-123"

    legacy = starter._parse_args(["Who is it?"])
    assert legacy.operation == "run"
    assert legacy.tenant == "tenant-demo"
    explicit_run = starter._parse_args(["run", "Who is it?"])
    assert explicit_run.operation == "run"


def test_cli_help_documents_idempotency_and_defaults(capsys):
    with pytest.raises(SystemExit) as exc_info:
        starter._parse_args(["create", "--help"])
    assert exc_info.value.code == 0
    output = capsys.readouterr().out
    assert "--idempotency-key" in output
    assert "tenant-demo" in output
    assert "600" in output
    assert "16" in output


def test_parse_args_supports_event_and_cancel():
    event = starter._parse_args(
        [
            "event",
            "job-1",
            "--event-id",
            "e-1",
            "--event-type",
            "APPROVAL_RESPONSE",
            "--approval-id",
            "job-1:approval:0",
            "--decision",
            "APPROVED",
            "--reason",
            "ok",
        ]
    )
    assert event.operation == "event"
    assert event.job_id == "job-1"
    assert event.event_job_id is None
    assert event.event_id == "e-1"
    assert event.event_type == "APPROVAL_RESPONSE"
    assert event.approval_id == "job-1:approval:0"
    assert event.decision == "APPROVED"
    assert event.reason == "ok"

    event_by_flag = starter._parse_args(
        [
            "event",
            "--job-id",
            "job-2",
            "--approval-id",
            "job-2:approval:0",
            "--decision",
            "REJECTED",
        ]
    )
    assert event_by_flag.operation == "event"
    assert event_by_flag.job_id is None
    assert event_by_flag.event_job_id == "job-2"
    assert event_by_flag.event_id is None
    assert event_by_flag.event_type == "APPROVAL_RESPONSE"
    assert event_by_flag.reason is None

    cancel = starter._parse_args(["cancel", "job-1", "--reason", "stop"])
    assert cancel.operation == "cancel"
    assert cancel.job_id == "job-1"
    assert cancel.reason == "stop"

    cancel_default = starter._parse_args(["cancel", "job-1"])
    assert cancel_default.operation == "cancel"
    assert cancel_default.reason == ""


def test_cli_help_documents_event_and_cancel(capsys):
    with pytest.raises(SystemExit) as exc_info:
        starter._parse_args(["event", "--help"])
    assert exc_info.value.code == 0
    output = capsys.readouterr().out
    for flag in (
        "--event-id",
        "--job-id",
        "--event-type",
        "--approval-id",
        "--decision",
        "--reason",
    ):
        assert flag in output

    with pytest.raises(SystemExit) as exc_info:
        starter._parse_args(["cancel", "--help"])
    assert exc_info.value.code == 0
    output = capsys.readouterr().out
    assert "--reason" in output



def test_prepare_storage_paths_creates_configured_directories(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    reports = tmp_path / "reports"
    db = tmp_path / "store" / "publications.db"
    artifacts = tmp_path / "store" / "artifacts"
    monkeypatch.setenv("REPORTS_DIR", str(reports))
    monkeypatch.setenv("PUBLICATIONS_DB", str(db))
    monkeypatch.setenv("PUBLICATIONS_DIR", str(artifacts))

    paths = prepare_storage_paths()

    assert paths.reports_dir == reports.resolve()
    assert paths.publications_db == db.resolve()
    assert paths.publications_dir == artifacts.resolve()
    assert paths.reports_dir.is_dir()
    assert paths.publications_db.parent.is_dir()
    assert paths.publications_dir.is_dir()


# ---------------------------------------------------------------------------
# Publication idempotency (existing SQLite sink, isolated tmp paths)
# ---------------------------------------------------------------------------


def test_concurrent_publication_same_key_creates_one_record_and_artifact(
    tmp_path: Path,
):
    db_path = tmp_path / "publications.db"
    artifacts_dir = tmp_path / "publications"
    store = SqlitePublicationStore(db_path, artifacts_dir)

    def publish_once(_index: int):
        return store.publish(
            "job-1", "tenant-a", "file:///tmp/final.md", "same-key"
        )

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(publish_once, range(8)))

    publication_ids = {result.publication_id for result in results}
    assert len(publication_ids) == 1
    assert sum(1 for result in results if not result.duplicate) == 1
    assert all(result.idempotency_key == "same-key" for result in results)

    with closing(sqlite3.connect(db_path)) as conn:
        rows = conn.execute(
            "SELECT idempotency_key, publication_id, job_id, tenant_id "
            "FROM publications"
        ).fetchall()
    assert len(rows) == 1
    assert rows[0][0] == "same-key"
    assert rows[0][1] == results[0].publication_id

    artifacts = list(artifacts_dir.glob("*.json"))
    assert len(artifacts) == 1
    assert _uri_to_path(results[0].uri) == artifacts[0]
    payload = json.loads(artifacts[0].read_text(encoding="utf-8"))
    assert payload["publication_id"] == results[0].publication_id
    assert payload["idempotency_key"] == "same-key"
    assert payload["job_id"] == "job-1"
    assert payload["tenant_id"] == "tenant-a"


def test_different_publication_keys_create_separate_records_and_artifacts(
    tmp_path: Path,
):
    db_path = tmp_path / "publications.db"
    artifacts_dir = tmp_path / "publications"
    store = SqlitePublicationStore(db_path, artifacts_dir)

    first = store.publish(
        "job-1", "tenant-a", "file:///tmp/first.md", "key-1"
    )
    second = store.publish(
        "job-2", "tenant-a", "file:///tmp/second.md", "key-2"
    )

    assert first.duplicate is False
    assert second.duplicate is False
    assert first.publication_id != second.publication_id
    with closing(sqlite3.connect(db_path)) as conn:
        count = conn.execute("SELECT COUNT(*) FROM publications").fetchone()[0]
    assert count == 2
    assert len(list(artifacts_dir.glob("*.json"))) == 2


def test_duplicate_publication_recreates_artifact_with_stored_metadata(
    tmp_path: Path,
):
    db_path = tmp_path / "publications.db"
    artifacts_dir = tmp_path / "publications"
    store = SqlitePublicationStore(db_path, artifacts_dir)

    first = store.publish(
        "job-1", "tenant-a", "file:///tmp/final.md", "key-1"
    )
    artifact = _uri_to_path(first.uri)
    artifact.unlink()

    repeated = store.publish(
        "job-other",
        "tenant-other",
        "file:///tmp/other.md",
        "key-1",
    )

    assert repeated.duplicate is True
    assert repeated.publication_id == first.publication_id
    assert artifact.is_file()
    payload = json.loads(artifact.read_text(encoding="utf-8"))
    assert payload["job_id"] == "job-1"
    assert payload["tenant_id"] == "tenant-a"
    assert payload["report_uri"] == "file:///tmp/final.md"



# ---------------------------------------------------------------------------
# Temporal integration tests
# ---------------------------------------------------------------------------


def _started_event_count(history) -> int:
    return sum(
        1
        for event in history.events
        if event.HasField("workflow_execution_started_event_attributes")
    )


@pytest.mark.asyncio
async def test_same_key_same_tenant_creates_one_workflow_running_and_closed(
    temporal_address: str, storage_env: Path
):
    client = await Client.connect(temporal_address)
    task_queue = f"test-job-creation-{uuid.uuid4().hex[:8]}"
    await ensure_scheduler(client, SchedulerConfig(), task_queue=task_queue)
    key = f"key-running-{uuid.uuid4().hex[:8]}"
    job = _job(tenant_id="tenant-a", idempotency_key=key)
    gate = asyncio.Event()
    _GATES[job.job_id] = gate
    try:
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=_activities(),
        ):
            first = await create_job(client, job, task_queue=task_queue)
            assert first.duplicate is False

            retry_running = await create_job(
                client,
                _job(
                    tenant_id="tenant-a",
                    idempotency_key=key,
                    now=_now() + timedelta(minutes=5),
                ),
                task_queue=task_queue,
            )
            assert retry_running.job.job_id == job.job_id
            assert retry_running.duplicate is True
            assert retry_running.job.created_at == job.created_at
            assert retry_running.job.deadline_at == job.deadline_at
            assert retry_running.job.priority == job.priority
            assert retry_running.job.max_steps == job.max_steps
            assert retry_running.job.idempotency_key == key

            running = await starter.get_status(client, job.job_id)
            assert isinstance(running, JobStateView)
            assert running.job_id == job.job_id

            with pytest.raises(IdempotencyConflictError):
                await create_job(
                    client,
                    _job(
                        tenant_id="tenant-a",
                        idempotency_key=key,
                        question="A different question?",
                        now=_now() + timedelta(minutes=6),
                    ),
                    task_queue=task_queue,
                )

            gate.set()
            result = await asyncio.wait_for(first.handle.result(), timeout=30)
            assert result.status == STATUS_SUCCEEDED
            assert result.report == "done"

            closed_retry = await create_job(
                client,
                _job(
                    tenant_id="tenant-a",
                    idempotency_key=key,
                    now=_now() + timedelta(hours=1),
                ),
                task_queue=task_queue,
            )
            assert closed_retry.job.job_id == job.job_id
            assert closed_retry.job.created_at == job.created_at
            assert closed_retry.duplicate is True

            history = await first.handle.fetch_history()
            assert _started_event_count(history) == 1

            with pytest.raises(IdempotencyConflictError):
                await create_job(
                    client,
                    _job(
                        tenant_id="tenant-a",
                        idempotency_key=key,
                        question="Another different question?",
                        now=_now() + timedelta(hours=2),
                    ),
                    task_queue=task_queue,
                )
            history = await first.handle.fetch_history()
            assert _started_event_count(history) == 1
            assert len(list((storage_env / "publications").glob("*.json"))) == 1
    finally:
        _GATES.pop(job.job_id, None)




@pytest.mark.asyncio
async def test_same_key_same_deadline_duration_returns_same_job(
    temporal_address: str, storage_env: Path
):
    client = await Client.connect(temporal_address)
    task_queue = f"test-job-creation-{uuid.uuid4().hex[:8]}"
    await ensure_scheduler(client, SchedulerConfig(), task_queue=task_queue)
    key = f"key-deadline-same-{uuid.uuid4().hex[:8]}"
    first_job = _job(
        tenant_id="tenant-a",
        idempotency_key=key,
        deadline_seconds=300,
    )
    retry_job = _job(
        tenant_id="tenant-a",
        idempotency_key=key,
        deadline_seconds=300,
        now=datetime.now(UTC) + timedelta(minutes=1),
    )

    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=_activities(),
    ):
        first = await create_job(client, first_job, task_queue=task_queue)
        repeated = await create_job(client, retry_job, task_queue=task_queue)
        result = await asyncio.wait_for(first.handle.result(), timeout=30)

    assert result.status == STATUS_SUCCEEDED
    assert repeated.job.job_id == first_job.job_id
    assert first.job.job_id == first_job.job_id
    assert repeated.duplicate is True
    assert repeated.job.created_at == first_job.created_at
    assert repeated.job.deadline_at == first_job.deadline_at

    history = await first.handle.fetch_history()
    assert _started_event_count(history) == 1


@pytest.mark.asyncio
async def test_same_key_different_deadline_duration_raises_conflict(
    temporal_address: str, storage_env: Path
):
    client = await Client.connect(temporal_address)
    task_queue = f"test-job-creation-{uuid.uuid4().hex[:8]}"
    await ensure_scheduler(client, SchedulerConfig(), task_queue=task_queue)
    key = f"key-deadline-conflict-{uuid.uuid4().hex[:8]}"
    first_job = _job(
        tenant_id="tenant-a",
        idempotency_key=key,
        deadline_seconds=300,
    )
    conflict_job = _job(
        tenant_id="tenant-a",
        idempotency_key=key,
        deadline_seconds=900,
        now=datetime.now(UTC) + timedelta(minutes=1),
    )

    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=_activities(),
    ):
        first = await create_job(client, first_job, task_queue=task_queue)
        with pytest.raises(IdempotencyConflictError):
            await create_job(client, conflict_job, task_queue=task_queue)
        result = await asyncio.wait_for(first.handle.result(), timeout=30)

    assert result.status == STATUS_SUCCEEDED
    history = await first.handle.fetch_history()
    assert _started_event_count(history) == 1


@pytest.mark.asyncio
async def test_different_tenants_same_key_do_not_collide(
    temporal_address: str, storage_env: Path
):
    client = await Client.connect(temporal_address)
    task_queue = f"test-job-creation-{uuid.uuid4().hex[:8]}"
    await ensure_scheduler(client, SchedulerConfig(), task_queue=task_queue)
    shared_key = f"shared-key-{uuid.uuid4().hex[:8]}"
    job_a = _job(tenant_id="tenant-a", idempotency_key=shared_key)
    job_b = _job(tenant_id="tenant-b", idempotency_key=shared_key)
    assert job_a.job_id != job_b.job_id

    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=_activities(),
    ):
        creation_a, creation_b = await asyncio.gather(
            create_job(client, job_a, task_queue=task_queue),
            create_job(client, job_b, task_queue=task_queue),
        )
        result_a, result_b = await asyncio.gather(
            asyncio.wait_for(creation_a.handle.result(), timeout=30),
            asyncio.wait_for(creation_b.handle.result(), timeout=30),
        )

    assert creation_a.job.job_id == job_a.job_id
    assert creation_b.job.job_id == job_b.job_id
    assert result_a.status == STATUS_SUCCEEDED
    assert result_b.status == STATUS_SUCCEEDED
    with closing(sqlite3.connect(storage_env / "publications.db")) as conn:
        keys = [
            row[0]
            for row in conn.execute(
                "SELECT idempotency_key FROM publications ORDER BY idempotency_key"
            ).fetchall()
        ]
    assert keys == sorted(
        [
            f"{job_a.job_id}:publish:final",
            f"{job_b.job_id}:publish:final",
        ]
    )
    assert len(list((storage_env / "publications").glob("*.json"))) == 2


@pytest.mark.asyncio
async def test_cli_create_repeat_status_and_conflict(
    temporal_address: str,
    storage_env: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys,
):
    monkeypatch.setenv("TEMPORAL_ADDRESS", temporal_address)
    client = await Client.connect(temporal_address)
    task_queue = f"test-job-creation-{uuid.uuid4().hex[:8]}"
    await ensure_scheduler(client, SchedulerConfig(), task_queue=task_queue)

    async def _create_on_test_queue(client, job):
        return await create_job(client, job, task_queue=task_queue)

    async def _ensure_on_test_queue(client, config=None, **kwargs):
        return await ensure_scheduler(client, config, task_queue=task_queue)

    monkeypatch.setattr(starter, "create_job", _create_on_test_queue)
    monkeypatch.setattr(starter, "ensure_scheduler", _ensure_on_test_queue)
    key = f"key-cli-{uuid.uuid4().hex[:8]}"
    question = "CLI question?"
    base_args = [
        "create",
        question,
        "--tenant",
        "tenant-cli",
        "--idempotency-key",
        key,
    ]

    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=_activities(),
    ):
        assert await starter.main(base_args) == 0
        created_output = capsys.readouterr().out
        expected_id = job_id_for("tenant-cli", key)
        assert f"job_id: {expected_id}" in created_output
        assert "tenant_id: tenant-cli" in created_output
        assert f"idempotency_key: {key}" in created_output
        assert "priority: 0" in created_output
        assert "max_steps: 16" in created_output
        assert "created_at:" in created_output
        assert "deadline_at:" in created_output
        assert "status: accepted" in created_output

        assert await starter.main(base_args) == 0
        repeated_output = capsys.readouterr().out
        assert f"job_id: {expected_id}" in repeated_output
        assert "status: existing" in repeated_output

        handle = client.get_workflow_handle(expected_id, result_type=JobResult)
        result = await asyncio.wait_for(handle.result(), timeout=30)

        conflict_args = [
            "create",
            "A different CLI question?",
            "--tenant",
            "tenant-cli",
            "--idempotency-key",
            key,
        ]
        with pytest.raises(SystemExit) as exc_info:
            await starter.main(conflict_args)
        assert "idempotency key" in str(exc_info.value)

    assert result.status == STATUS_SUCCEEDED

    assert await starter.main(["status", expected_id]) == 0
    status_output = capsys.readouterr().out
    assert f"job_id: {expected_id}" in status_output
    assert "status: SUCCEEDED" in status_output
    assert "done" in status_output
    assert "publication:" in status_output

    history = await handle.fetch_history()
    assert _started_event_count(history) == 1

