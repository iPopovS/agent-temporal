"""Part 2 event-driven lifecycle, deadline, cancellation and race tests.

These tests use the ephemeral ``WorkflowEnvironment`` fixture and the
deterministic fake Activities from ``fault_harness``. No LLM, API key or
OpenViking corpus is required.

Scenarios:

1. ``test_approval_on_time_continues_and_completes`` — the approval arrives on
   time, the job continues and completes.
2. ``test_approval_wait_times_out_at_deadline`` — the approval does not
   arrive, the job times out at its deadline (``TIMED_OUT`` /
   ``deadline_expired``).
3. ``test_duplicate_event_is_rejected_without_second_transition_or_publication``
   — the same event is delivered more than once: no duplicate transition or
   publication, the duplicate ``event_id`` is rejected.
4. ``test_approval_after_cancellation_is_rejected_and_terminal_state_unchanged``
   and ``test_approval_after_timeout_is_rejected_and_terminal_state_unchanged``
   — an approval after cancellation or timeout never changes the terminal
   state, is rejected and creates no publication.
5. ``test_approval_cancel_and_step_completion_race_resolves_to_cancelled`` —
   near-simultaneous approval, cancellation and step completion follow the
   documented race-resolution rule.
6. ``tests/temporal/test_waiting_state_recovery.py`` — a Worker restart while
   waiting preserves the wait state, deadline and correlation.

Additional assertions: invalid transitions and terminal immutability
(``test_invalid_event_transitions_are_rejected_with_machine_readable_reasons``,
``test_event_rejection_reasons_direct``), cancellation while queued, running
and waiting with the time until processing stops, queue time counted in the
deadline, duplicate/late event counters, one publication per idempotency key
and correlated logs.

Run with::

    uv run --locked pytest tests/temporal/test_part2_lifecycle.py -q
    uv run --locked pytest tests/temporal -q

Every test isolates ``REPORTS_DIR``, ``PUBLICATIONS_DB`` and
``PUBLICATIONS_DIR`` under pytest ``tmp_path`` (``storage_env``); nothing uses
the repository's ``reports/`` or ``data/`` as scratch space.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import fault_harness
import pytest
from temporalio.client import (
    WorkflowExecutionStatus,
    WorkflowFailureError,
)
from temporalio.exceptions import is_cancelled_exception
from temporalio.service import RPCError
from temporalio.worker import Replayer, Worker

from openviking_agent.temporal import workflows
from openviking_agent.temporal.models import (
    ACTION_COMPLETE,
    ACTION_REQUEST_APPROVAL,
    DECISION_APPROVED,
    DECISION_REJECTED,
    ERROR_APPROVAL_REJECTED,
    ERROR_CANCELLED,
    ERROR_DEADLINE_EXPIRED,
    EVENT_APPROVAL_RESPONSE,
    STATUS_CANCELLED,
    STATUS_FAILED,
    STATUS_QUEUED,
    STATUS_RUNNING,
    STATUS_SUCCEEDED,
    STATUS_TIMED_OUT,
    STATUS_WAITING_EVENT,
    TERMINAL_STATUSES,
    ApprovalEvent,
    JobState,
)
from openviking_agent.temporal.scheduler import (
    SchedulerConfig,
    SchedulerWorkflow,
    ensure_scheduler,
)
from openviking_agent.temporal.workflows import (
    AgentJobWorkflow,
    resolve_race_outcome,
)


async def _wait_for_status(handle, status: str, timeout: float = 30.0):
    async def predicate():
        state = await handle.query(AgentJobWorkflow.get_state)
        return state if state.status == status else None

    return await fault_harness.wait_until(
        predicate, timeout=timeout, description=f"status {status}"
    )


async def _wait_for_activity(
    harness: fault_harness.Harness,
    activity: str,
    step_number: int,
    timeout: float = 30.0,
) -> None:
    await fault_harness.wait_until(
        lambda: fault_harness.filter_records(
            harness.recorder.events,
            event="started",
            activity=activity,
            step_number=step_number,
        ),
        timeout=timeout,
        description=f"{activity} step {step_number} started",
    )


def _logs(caplog, logger_name: str) -> list[dict]:
    payloads: list[dict] = []
    for record in caplog.records:
        if record.name != logger_name:
            continue
        try:
            payloads.append(json.loads(record.getMessage()))
        except json.JSONDecodeError:
            continue
    return payloads


def _workflow_logs(caplog) -> list[dict]:
    return [
        item
        for item in _logs(caplog, "temporalio.workflow")
        if item.get("component") == "workflow"
    ]


def _activity_logs(caplog) -> list[dict]:
    return _logs(caplog, "temporalio.activity")


def _transitions(payloads: list[dict]) -> list[tuple[str, str]]:
    return [
        (item["from_status"], item["to_status"])
        for item in payloads
        if item["event"] == "state_transition"
    ]


def _approval_scripts(job_id: str) -> fault_harness.DecisionScripts:
    return fault_harness.DecisionScripts(
        [
            fault_harness.DecisionScript(
                job_id=job_id,
                step_number=0,
                action=fault_harness.SCRIPT_REQUEST_APPROVAL,
                report="Draft report body",
            )
        ]
    )


def _complete_scripts(job_id: str) -> fault_harness.DecisionScripts:
    return fault_harness.DecisionScripts(
        [
            fault_harness.DecisionScript(
                job_id=job_id,
                step_number=0,
                action=fault_harness.SCRIPT_COMPLETE,
                report="Final answer.",
            )
        ]
    )


def _approval_event(
    job_id: str,
    approval_id: str,
    *,
    event_id: str = "approval-1",
    decision: str = DECISION_APPROVED,
    event_type: str = EVENT_APPROVAL_RESPONSE,
    reason: str | None = None,
) -> ApprovalEvent:
    return ApprovalEvent(
        event_id=event_id,
        job_id=job_id,
        event_type=event_type,
        approval_id=approval_id,
        decision=decision,
        reason=reason,
    )


def _publication_db(storage_env: Path) -> Path:
    return storage_env / "publications.db"


def _assert_single_publication(storage_env: Path, job_id: str) -> dict:
    """Assert exactly one logical publication for the job's idempotency key."""
    rows = fault_harness.publication_rows(_publication_db(storage_env))
    assert len(rows) == 1
    row = rows[0]
    assert row["idempotency_key"] == f"{job_id}:publish:final"
    assert row["job_id"] == job_id
    artifacts = list((storage_env / "publications").glob("*.json"))
    assert [path.stem for path in artifacts] == [row["publication_id"]]
    return row


def _assert_no_publication(storage_env: Path) -> None:
    assert fault_harness.publication_rows(_publication_db(storage_env)) == []
    artifacts_dir = storage_env / "publications"
    assert not artifacts_dir.exists() or list(artifacts_dir.glob("*.json")) == []


def _workflow_with_state(
    status: str,
    *,
    deadline_at: datetime | None = None,
    job_id: str = "job-1",
) -> AgentJobWorkflow:
    """Build a Workflow instance with a durable state for direct handler tests."""
    wf = AgentJobWorkflow()
    wf._state = JobState(
        job_id=job_id,
        tenant_id="tenant-test",
        status=status,
        step_number=0,
        agent_state=[],
        completed_steps=[],
        deadline_at=deadline_at or datetime.now(UTC) + timedelta(minutes=1),
        approval_id=f"{job_id}:approval:0",
    )
    return wf


@pytest.mark.asyncio
async def test_approval_on_time_continues_and_completes(
    temporal_env, storage_env: Path, caplog
):
    """Scenario 1: the approval arrives on time; the job continues and completes."""
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120)
    harness = fault_harness.Harness(scripts=_approval_scripts(job.job_id))
    ledger = fault_harness.EventLedger()
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=fault_harness.build_fake_activities(harness),
        ):
            handle = await temporal_env.client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            assert state.approval_id == f"{job.job_id}:approval:0"
            assert state.draft_uri is not None
            assert state.deadline_at == job.deadline_at

            record = await fault_harness.submit_event(
                handle,
                _approval_event(job.job_id, state.approval_id),
                ledger=ledger,
            )
            assert record.accepted is True
            assert record.reason == "accepted"
            assert record.status == STATUS_WAITING_EVENT
            assert record.completed_at >= record.submitted_at

            result = await asyncio.wait_for(handle.result(), timeout=30)
            final_state = await handle.query(AgentJobWorkflow.get_state)

    assert result.status == STATUS_SUCCEEDED
    assert result.error is None
    assert result.steps_completed == 2
    assert result.report == "Draft report body"
    assert result.publication is not None
    assert result.publication.duplicate is False
    assert final_state.status == STATUS_SUCCEEDED
    assert [step.action for step in final_state.completed_steps] == [
        ACTION_REQUEST_APPROVAL,
        ACTION_COMPLETE,
    ]

    records = list(harness.recorder.events)
    assert (
        fault_harness.attempt_numbers(
            records, activity="save_draft", step_number=0
        )
        == [1]
    )
    assert fault_harness.activity_counts(records, event="completed") == {
        "decide_next_action": 2,
        "save_draft": 1,
        "save_final_report": 1,
        "publish_report": 1,
    }
    assert fault_harness.step_counts(records, event="started") == {0: 2, 1: 3}

    # One logical publication for the job's idempotency key.
    _assert_single_publication(storage_env, job.job_id)

    # Event counters: one accepted event, no duplicates, no late events.
    assert len(ledger.accepted) == 1
    assert ledger.duplicates == []
    assert ledger.late == []

    payloads = _workflow_logs(caplog)
    transitions = _transitions(payloads)
    assert (STATUS_QUEUED, STATUS_RUNNING) in transitions
    assert (STATUS_RUNNING, STATUS_WAITING_EVENT) in transitions
    assert (STATUS_WAITING_EVENT, STATUS_RUNNING) in transitions
    assert (STATUS_RUNNING, STATUS_SUCCEEDED) in transitions
    accepted = [
        item
        for item in payloads
        if item["event"] == "approval_event" and item["accepted"] is True
    ]
    assert len(accepted) == 1
    assert accepted[0]["event_id"] == "approval-1"



@pytest.mark.asyncio
async def test_rejected_approval_fails_without_publication(
    temporal_env, storage_env: Path
):
    """A rejection that arrives on time ends the job FAILED, unpublished."""
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120)
    harness = fault_harness.Harness(scripts=_approval_scripts(job.job_id))
    ledger = fault_harness.EventLedger()
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=fault_harness.build_fake_activities(harness),
    ):
        handle = await temporal_env.client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
        record = await fault_harness.submit_event(
            handle,
            _approval_event(
                job.job_id,
                state.approval_id,
                event_id="reject-1",
                decision=DECISION_REJECTED,
                reason="needs more evidence",
            ),
            ledger=ledger,
        )
        assert (record.accepted, record.reason) == (True, "accepted")
        result = await asyncio.wait_for(handle.result(), timeout=30)

    assert result.status == STATUS_FAILED
    assert result.error == ERROR_APPROVAL_REJECTED
    assert result.rejection_reason == "needs more evidence"
    assert result.steps_completed == 0
    assert result.draft_id == f"{job.job_id}:draft:0"
    assert result.publication is None
    assert (
        fault_harness.filter_records(
            harness.recorder.events, activity="publish_report"
        )
        == []
    )
    _assert_no_publication(storage_env)
    assert len(ledger.accepted) == 1


@pytest.mark.asyncio
async def test_queue_time_counts_toward_deadline(
    temporal_env, storage_env: Path
):
    """The deadline includes queue time: no Worker, wait past it, then start."""
    job = fault_harness.make_job(deadline_seconds=0.5)
    harness = fault_harness.Harness()
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    # Start the Workflow with no Worker polling the task queue, so the job
    # waits in the queue past its absolute deadline.
    handle = await temporal_env.client.start_workflow(
        AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
    )
    await asyncio.sleep(1.0)

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=fault_harness.build_fake_activities(harness),
    ):
        result = await asyncio.wait_for(handle.result(), timeout=30)
        history = await fault_harness.fetch_history_events(handle)

    assert result.status == STATUS_TIMED_OUT
    assert result.error == ERROR_DEADLINE_EXPIRED
    assert result.steps_completed == 0
    assert result.publication is None
    assert harness.recorder.events == []
    # No Activity was scheduled: the deadline was checked before any step.
    names = fault_harness.history_event_names(history)
    assert "ACTIVITY_TASK_SCHEDULED" not in names
    assert names[-1] == "WORKFLOW_EXECUTION_COMPLETED"
    _assert_no_publication(storage_env)


@pytest.mark.asyncio
async def test_approval_wait_times_out_at_deadline(
    temporal_env, storage_env: Path, caplog
):
    """Scenario 2: no approval arrives; the job times out at its deadline."""
    job = fault_harness.make_job(require_approval=True, deadline_seconds=1.0)
    harness = fault_harness.Harness(scripts=_approval_scripts(job.job_id))
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)
    started = time.time()

    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=fault_harness.build_fake_activities(harness),
        ):
            handle = await temporal_env.client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            assert state.approval_id == f"{job.job_id}:approval:0"
            result = await asyncio.wait_for(handle.result(), timeout=30)
    elapsed = time.time() - started

    assert result.status == STATUS_TIMED_OUT
    assert result.error == ERROR_DEADLINE_EXPIRED
    assert result.steps_completed == 0
    assert result.draft_id == f"{job.job_id}:draft:0"
    assert result.draft_uri is not None
    assert result.publication is None
    assert (
        fault_harness.attempt_numbers(
            harness.recorder.events, activity="save_draft", step_number=0
        )
        == [1]
    )
    # The wait ended at the deadline, not before it and not much later.
    assert elapsed >= 0.8
    assert elapsed < 15.0
    # No step ran after the wait and nothing was published.
    assert (
        fault_harness.filter_records(
            harness.recorder.events, activity="publish_report"
        )
        == []
    )
    assert fault_harness.activity_counts(harness.recorder.events) == {
        "decide_next_action": 1,
        "save_draft": 1,
    }
    _assert_no_publication(storage_env)

    payloads = _workflow_logs(caplog)
    transitions = _transitions(payloads)
    assert (STATUS_RUNNING, STATUS_WAITING_EVENT) in transitions
    assert (STATUS_WAITING_EVENT, STATUS_TIMED_OUT) in transitions
    assert (STATUS_RUNNING, STATUS_SUCCEEDED) not in transitions
    expired = [item for item in payloads if item["event"] == "deadline_expired"]
    assert len(expired) == 1
    assert expired[0]["reason"] == ERROR_DEADLINE_EXPIRED
    assert expired[0]["status"] == STATUS_WAITING_EVENT
    assert expired[0]["approval_id"] == f"{job.job_id}:approval:0"


@pytest.mark.asyncio
async def test_duplicate_event_is_rejected_without_second_transition_or_publication(
    temporal_env, storage_env: Path, caplog
):
    """Scenario 3: the same event delivered twice changes nothing twice."""
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120)
    # Step 1 is slow so the Workflow is still open when the duplicate arrives.
    plan = fault_harness.FaultPlan(
        rules=(
            fault_harness.FaultRule(
                activity="decide_next_action",
                action=fault_harness.FAULT_SLEEP,
                step_number=1,
                delay_seconds=2.0,
            ),
        )
    )
    harness = fault_harness.Harness(
        scripts=_approval_scripts(job.job_id), plan=plan
    )
    ledger = fault_harness.EventLedger()
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=fault_harness.build_fake_activities(harness),
        ):
            handle = await temporal_env.client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            event = _approval_event(
                job.job_id, state.approval_id, event_id="dup-1"
            )

            first = await fault_harness.submit_event(
                handle, event, ledger=ledger
            )
            assert (first.accepted, first.reason) == (True, "accepted")

            duplicate = await fault_harness.submit_event(
                handle, event, ledger=ledger
            )
            assert duplicate.accepted is False
            assert duplicate.reason == "duplicate_event"
            assert duplicate.status in (STATUS_WAITING_EVENT, STATUS_RUNNING)

            result = await asyncio.wait_for(handle.result(), timeout=30)
            final_state = await handle.query(AgentJobWorkflow.get_state)

    assert result.status == STATUS_SUCCEEDED
    assert result.steps_completed == 2
    assert final_state.status == STATUS_SUCCEEDED

    records = list(harness.recorder.events)
    # One draft, one decision per step, one publication: nothing ran twice.
    assert fault_harness.activity_counts(records, event="started") == {
        "decide_next_action": 2,
        "save_draft": 1,
        "save_final_report": 1,
        "publish_report": 1,
    }
    assert (
        fault_harness.attempt_numbers(
            records, activity="save_draft", step_number=0
        )
        == [1]
    )
    assert (
        fault_harness.attempt_numbers(
            records, activity="publish_report", step_number=1
        )
        == [1]
    )
    _assert_single_publication(storage_env, job.job_id)

    # Event counters: one accepted, one duplicate, no late events.
    assert len(ledger.accepted) == 1
    assert len(ledger.duplicates) == 1
    assert ledger.late == []
    assert ledger.reasons() == {"accepted": 1, "duplicate_event": 1}

    payloads = _workflow_logs(caplog)
    transitions = _transitions(payloads)
    assert transitions.count((STATUS_WAITING_EVENT, STATUS_RUNNING)) == 1
    assert transitions.count((STATUS_RUNNING, STATUS_SUCCEEDED)) == 1
    events = [item for item in payloads if item["event"] == "approval_event"]
    assert [
        (item["event_id"], item["accepted"], item["reason"]) for item in events
    ] == [
        ("dup-1", True, "accepted"),
        ("dup-1", False, "duplicate_event"),
    ]



@pytest.mark.asyncio
async def test_approval_after_cancellation_is_rejected_and_terminal_state_unchanged(
    temporal_env, storage_env: Path, caplog
):
    """Scenario 4a: an approval after cancellation is rejected; nothing changes."""
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120)
    harness = fault_harness.Harness(scripts=_approval_scripts(job.job_id))
    ledger = fault_harness.EventLedger()
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=fault_harness.build_fake_activities(harness),
        ):
            handle = await temporal_env.client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            approval_id = state.approval_id
            await handle.cancel(reason="cancelled before approval")
            with pytest.raises(WorkflowFailureError) as exc_info:
                await asyncio.wait_for(handle.result(), timeout=30)
            description = await handle.describe()

            late = await fault_harness.submit_event(
                handle,
                _approval_event(job.job_id, approval_id, event_id="late-1"),
                ledger=ledger,
            )
            description_after = await handle.describe()

    assert is_cancelled_exception(exc_info.value.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED
    assert description_after.status == WorkflowExecutionStatus.CANCELED
    # The event was rejected (the execution is closed) and recorded as late.
    assert late.accepted is None
    assert late.error is not None
    assert late.late is True
    assert ledger.late == [late]
    assert ledger.accepted == []

    # No publication and no step after the cancellation.
    assert (
        fault_harness.filter_records(
            harness.recorder.events, activity="publish_report"
        )
        == []
    )
    _assert_no_publication(storage_env)

    payloads = _workflow_logs(caplog)
    transitions = _transitions(payloads)
    assert (STATUS_WAITING_EVENT, STATUS_CANCELLED) in transitions
    assert (STATUS_RUNNING, STATUS_SUCCEEDED) not in transitions
    finished = [item for item in payloads if item["event"] == "job_finished"]
    assert len(finished) == 1
    assert finished[0]["status"] == STATUS_CANCELLED
    assert finished[0]["error"] == ERROR_CANCELLED


@pytest.mark.asyncio
async def test_approval_after_timeout_is_rejected_and_terminal_state_unchanged(
    temporal_env, storage_env: Path
):
    """Scenario 4b: an approval after the deadline is rejected; nothing changes."""
    job = fault_harness.make_job(require_approval=True, deadline_seconds=1.0)
    harness = fault_harness.Harness(scripts=_approval_scripts(job.job_id))
    ledger = fault_harness.EventLedger()
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=fault_harness.build_fake_activities(harness),
    ):
        handle = await temporal_env.client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
        approval_id = state.approval_id
        result = await asyncio.wait_for(handle.result(), timeout=30)
        assert result.status == STATUS_TIMED_OUT

        late = await fault_harness.submit_event(
            handle,
            _approval_event(job.job_id, approval_id, event_id="late-timeout"),
            ledger=ledger,
        )
        result_again = await handle.result()
        description = await handle.describe()

    assert late.accepted is None
    assert late.error is not None
    assert late.late is True
    assert ledger.late == [late]
    assert ledger.accepted == []

    # The terminal state is unchanged and no publication was created.
    assert result_again.status == STATUS_TIMED_OUT
    assert result_again.error == ERROR_DEADLINE_EXPIRED
    assert result_again.publication is None
    assert description.status == WorkflowExecutionStatus.COMPLETED
    assert (
        fault_harness.filter_records(
            harness.recorder.events, activity="publish_report"
        )
        == []
    )
    _assert_no_publication(storage_env)



@pytest.mark.asyncio
async def test_cancel_while_queued(
    temporal_env, storage_env: Path, caplog
):
    job = fault_harness.make_job(deadline_seconds=120)
    harness = fault_harness.Harness()
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)
    probe = fault_harness.CancellationProbe(reason="cancel queued")

    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        handle = await temporal_env.client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        await probe.request(handle)
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=fault_harness.build_fake_activities(harness),
        ):
            with pytest.raises(WorkflowFailureError) as exc_info:
                await asyncio.wait_for(handle.result(), timeout=30)
            probe.observe_closed()
            description = await handle.describe()

    assert is_cancelled_exception(exc_info.value.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED
    assert harness.recorder.events == []
    # Processing stopped at the cancel request: no Activity ever ran.
    probe.observe_stop(harness.recorder.events)
    assert probe.stop_seconds == 0.0
    assert probe.close_seconds is not None
    assert probe.close_seconds < 10.0

    payloads = _workflow_logs(caplog)
    transitions = _transitions(payloads)
    assert (STATUS_QUEUED, STATUS_CANCELLED) in transitions
    observed = [item for item in payloads if item["event"] == "cancellation_observed"]
    assert len(observed) == 1
    assert observed[0]["cancel_reason"] == "cancel queued"
    assert observed[0]["status"] == STATUS_QUEUED
    finished = [item for item in payloads if item["event"] == "job_finished"]
    assert len(finished) == 1
    assert finished[0]["status"] == STATUS_CANCELLED
    assert finished[0]["error"] == ERROR_CANCELLED
    assert finished[0]["cancel_reason"] == "cancel queued"


@pytest.mark.asyncio
async def test_cancel_while_running(
    temporal_env, storage_env: Path, caplog
):
    job = fault_harness.make_job(deadline_seconds=120)
    plan = fault_harness.FaultPlan(
        rules=(
            fault_harness.FaultRule(
                activity="decide_next_action",
                action=fault_harness.FAULT_SLEEP,
                step_number=0,
                delay_seconds=30.0,
            ),
        )
    )
    harness = fault_harness.Harness(plan=plan)
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=fault_harness.build_fake_activities(harness),
        ):
            handle = await temporal_env.client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            await _wait_for_activity(harness, "decide_next_action", 0)
            probe = fault_harness.CancellationProbe(reason="cancel running")
            await probe.request(handle)
            with pytest.raises(WorkflowFailureError) as exc_info:
                await asyncio.wait_for(handle.result(), timeout=30)
            probe.observe_closed()
            description = await handle.describe()
            # Snapshot the harness records and history while the Worker is
            # still running: the in-flight Activity is abandoned (TRY_CANCEL)
            # and only stops when the Worker shuts down.
            records = list(harness.recorder.events)
            history = await fault_harness.fetch_history_events(handle)

    assert is_cancelled_exception(exc_info.value.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED
    # Processing stopped at the cancel request: the in-flight Activity did not
    # complete and no new step was started.
    assert fault_harness.records_after(records, probe.requested_at) == []
    assert (
        fault_harness.filter_records(
            records, event="completed", activity="decide_next_action", step_number=0
        )
        == []
    )
    assert fault_harness.filter_records(records, step_number=1) == []
    probe.observe_stop(records)
    assert probe.stop_seconds == 0.0
    assert probe.close_seconds is not None
    assert probe.close_seconds < 10.0

    # Temporal history: the cancel was requested for the in-flight Activity
    # and the execution closed CANCELED without an Activity completion.
    names = fault_harness.history_event_names(history)
    assert "WORKFLOW_EXECUTION_CANCEL_REQUESTED" in names
    assert "ACTIVITY_TASK_CANCEL_REQUESTED" in names
    assert "ACTIVITY_TASK_COMPLETED" not in names
    assert names[-1] == "WORKFLOW_EXECUTION_CANCELED"

    payloads = _workflow_logs(caplog)
    transitions = _transitions(payloads)
    assert (STATUS_RUNNING, STATUS_CANCELLED) in transitions
    observed = [item for item in payloads if item["event"] == "cancellation_observed"]
    assert len(observed) == 1
    assert observed[0]["cancel_reason"] == "cancel running"
    finished = [item for item in payloads if item["event"] == "job_finished"]
    assert len(finished) == 1
    assert finished[0]["status"] == STATUS_CANCELLED
    assert finished[0]["error"] == ERROR_CANCELLED



@pytest.mark.asyncio
async def test_cancel_while_waiting(
    temporal_env, storage_env: Path, caplog
):
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120)
    harness = fault_harness.Harness(scripts=_approval_scripts(job.job_id))
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=fault_harness.build_fake_activities(harness),
        ):
            handle = await temporal_env.client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            assert state.approval_id == f"{job.job_id}:approval:0"
            probe = fault_harness.CancellationProbe(reason="cancel waiting")
            await probe.request(handle)
            with pytest.raises(WorkflowFailureError) as exc_info:
                await asyncio.wait_for(handle.result(), timeout=30)
            probe.observe_closed()
            description = await handle.describe()

    assert is_cancelled_exception(exc_info.value.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED
    # The durable wait was interrupted: no Activity ran after the request.
    probe.observe_stop(harness.recorder.events)
    assert probe.stop_seconds == 0.0
    assert probe.close_seconds is not None
    assert probe.close_seconds < 10.0
    assert (
        fault_harness.records_after(harness.recorder.events, probe.requested_at)
        == []
    )
    _assert_no_publication(storage_env)

    payloads = _workflow_logs(caplog)
    transitions = _transitions(payloads)
    assert (STATUS_WAITING_EVENT, STATUS_CANCELLED) in transitions
    observed = [item for item in payloads if item["event"] == "cancellation_observed"]
    assert len(observed) == 1
    assert observed[0]["cancel_reason"] == "cancel waiting"
    assert observed[0]["approval_id"] == f"{job.job_id}:approval:0"
    finished = [item for item in payloads if item["event"] == "job_finished"]
    assert len(finished) == 1
    assert finished[0]["status"] == STATUS_CANCELLED
    assert finished[0]["error"] == ERROR_CANCELLED



@pytest.mark.asyncio
async def test_cancel_after_approval_keeps_accepted_event(
    temporal_env, storage_env: Path, caplog
):
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120)
    plan = fault_harness.FaultPlan(
        rules=(
            fault_harness.FaultRule(
                activity="decide_next_action",
                action=fault_harness.FAULT_SLEEP,
                step_number=1,
                delay_seconds=30.0,
            ),
        )
    )
    harness = fault_harness.Harness(
        scripts=_approval_scripts(job.job_id), plan=plan
    )
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=fault_harness.build_fake_activities(harness),
        ):
            handle = await temporal_env.client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            ack = await handle.execute_update(
                AgentJobWorkflow.submit_event,
                ApprovalEvent(
                    event_id="approval-race",
                    job_id=job.job_id,
                    event_type=EVENT_APPROVAL_RESPONSE,
                    approval_id=state.approval_id,
                    decision=DECISION_APPROVED,
                ),
            )
            assert ack.accepted is True
            await _wait_for_activity(harness, "decide_next_action", 1)
            await handle.cancel(reason="cancel after approval")
            with pytest.raises(WorkflowFailureError) as exc_info:
                await asyncio.wait_for(handle.result(), timeout=30)
            description = await handle.describe()

    assert is_cancelled_exception(exc_info.value.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED
    payloads = _workflow_logs(caplog)
    transitions = [
        (item["from_status"], item["to_status"])
        for item in payloads
        if item["event"] == "state_transition"
    ]
    assert (STATUS_WAITING_EVENT, STATUS_RUNNING) in transitions
    assert (STATUS_RUNNING, STATUS_CANCELLED) in transitions
    accepted = [
        item
        for item in payloads
        if item["event"] == "approval_event" and item["accepted"] is True
    ]
    assert len(accepted) == 1
    assert accepted[0]["event_id"] == "approval-race"
    finished = [item for item in payloads if item["event"] == "job_finished"]
    assert len(finished) == 1
    assert finished[0]["status"] == STATUS_CANCELLED



@pytest.mark.asyncio
async def test_cancel_during_step_completion(
    temporal_env, storage_env: Path, caplog
):
    job = fault_harness.make_job(deadline_seconds=120)
    scripts = fault_harness.DecisionScripts(
        [
            fault_harness.DecisionScript(
                job_id=job.job_id,
                step_number=0,
                action=fault_harness.SCRIPT_COMPLETE,
                report="Final answer.",
            )
        ]
    )
    plan = fault_harness.FaultPlan(
        rules=(
            fault_harness.FaultRule(
                activity="publish_report",
                action=fault_harness.FAULT_SLEEP,
                step_number=0,
                delay_seconds=30.0,
            ),
        )
    )
    harness = fault_harness.Harness(scripts=scripts, plan=plan)
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=fault_harness.build_fake_activities(harness),
        ):
            handle = await temporal_env.client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            await _wait_for_activity(harness, "publish_report", 0)
            probe = fault_harness.CancellationProbe(reason="cancel publish")
            await probe.request(handle)
            with pytest.raises(WorkflowFailureError) as exc_info:
                await asyncio.wait_for(handle.result(), timeout=30)
            probe.observe_closed()
            description = await handle.describe()
            records = list(harness.recorder.events)

    assert is_cancelled_exception(exc_info.value.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED
    # The in-flight publication was cancelled before it committed: no
    # publication row and no artifact were created.
    assert (
        fault_harness.filter_records(
            records, event="committed", activity="publish_report"
        )
        == []
    )
    _assert_no_publication(storage_env)
    probe.observe_stop(records)
    assert probe.stop_seconds == 0.0
    assert probe.close_seconds is not None
    assert probe.close_seconds < 10.0
    payloads = _workflow_logs(caplog)
    transitions = _transitions(payloads)
    assert (STATUS_RUNNING, STATUS_CANCELLED) in transitions
    assert (STATUS_RUNNING, STATUS_SUCCEEDED) not in transitions
    finished = [item for item in payloads if item["event"] == "job_finished"]
    assert len(finished) == 1
    assert finished[0]["status"] == STATUS_CANCELLED


@pytest.mark.asyncio
async def test_approval_cancel_and_step_completion_race_resolves_to_cancelled(
    temporal_env, storage_env: Path, caplog
):
    """Scenario 5: approval, cancellation and step completion almost simultaneous."""
    # The documented rule: cancellation outranks deadline, failure and success.
    assert (
        resolve_race_outcome(
            cancelled=True,
            deadline_expired=True,
            approval_rejected=True,
            step_completed=True,
        )
        == STATUS_CANCELLED
    )

    job = fault_harness.make_job(require_approval=True, deadline_seconds=120)
    # Step 1 is slow, so the job cannot complete before the cancel is delivered.
    plan = fault_harness.FaultPlan(
        rules=(
            fault_harness.FaultRule(
                activity="decide_next_action",
                action=fault_harness.FAULT_SLEEP,
                step_number=1,
                delay_seconds=5.0,
            ),
        )
    )
    harness = fault_harness.Harness(
        scripts=_approval_scripts(job.job_id), plan=plan
    )
    ledger = fault_harness.EventLedger()
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=fault_harness.build_fake_activities(harness),
        ):
            handle = await temporal_env.client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            approval_id = state.approval_id

            # Deliver the approval and the cancellation at the same time.
            approval_task = asyncio.create_task(
                fault_harness.submit_event(
                    handle,
                    _approval_event(job.job_id, approval_id, event_id="race-1"),
                    ledger=ledger,
                )
            )
            cancel_task = asyncio.create_task(handle.cancel(reason="race cancel"))
            await asyncio.gather(approval_task, cancel_task)

            with pytest.raises(WorkflowFailureError) as exc_info:
                await asyncio.wait_for(handle.result(), timeout=30)
            description = await handle.describe()

            # Nothing changes the terminal state afterwards.
            try:
                await handle.cancel(reason="second cancel")
            except RPCError:
                pass
            late = await fault_harness.submit_event(
                handle,
                _approval_event(job.job_id, approval_id, event_id="race-late"),
                ledger=ledger,
            )
            description_after = await handle.describe()

    assert is_cancelled_exception(exc_info.value.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED
    assert description_after.status == WorkflowExecutionStatus.CANCELED
    assert late.late is True
    assert len(ledger.events) == 2
    # The approval was either accepted before the cancel was observed or
    # rejected because the execution had already closed; either way the job
    # ends CANCELLED and never publishes.
    assert len(ledger.accepted) <= 1
    assert (
        fault_harness.filter_records(
            harness.recorder.events, activity="publish_report"
        )
        == []
    )
    _assert_no_publication(storage_env)

    payloads = _workflow_logs(caplog)
    transitions = _transitions(payloads)
    assert transitions[-1][1] == STATUS_CANCELLED
    assert all(to_status != STATUS_SUCCEEDED for _, to_status in transitions)
    finished = [item for item in payloads if item["event"] == "job_finished"]
    assert len(finished) == 1
    assert finished[0]["status"] == STATUS_CANCELLED
    assert finished[0]["error"] == ERROR_CANCELLED



@pytest.mark.asyncio
async def test_cancel_after_terminal_does_not_change_state(
    temporal_env, storage_env: Path
):
    job = fault_harness.make_job(deadline_seconds=120)
    harness = fault_harness.Harness(scripts=_complete_scripts(job.job_id))
    ledger = fault_harness.EventLedger()
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=fault_harness.build_fake_activities(harness),
    ):
        handle = await temporal_env.client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        result = await asyncio.wait_for(handle.result(), timeout=30)
        assert result.status == STATUS_SUCCEEDED

        # A cancel request after the terminal state is a no-op at the server
        # (or an RPC error); it must not change the terminal state.
        try:
            await handle.cancel(reason="too late")
        except RPCError:
            pass
        description = await handle.describe()
        assert description.status == WorkflowExecutionStatus.COMPLETED
        result_again = await handle.result()
        assert result_again.status == STATUS_SUCCEEDED

        # A late approval event is rejected and changes nothing either.
        late = await fault_harness.submit_event(
            handle,
            _approval_event(
                job.job_id, f"{job.job_id}:approval:0", event_id="late"
            ),
            ledger=ledger,
        )
        result_after_event = await handle.result()

    assert late.late is True
    assert ledger.accepted == []
    assert result_after_event.status == STATUS_SUCCEEDED
    assert result_after_event.publication == result.publication
    _assert_single_publication(storage_env, job.job_id)


@pytest.mark.asyncio
async def test_cancelled_workflow_replays(
    temporal_env, storage_env: Path
):
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120)
    harness = fault_harness.Harness(scripts=_approval_scripts(job.job_id))
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=fault_harness.build_fake_activities(harness),
    ):
        handle = await temporal_env.client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        await _wait_for_status(handle, STATUS_WAITING_EVENT)
        await handle.cancel(reason="replay cancel")
        with pytest.raises(WorkflowFailureError):
            await asyncio.wait_for(handle.result(), timeout=30)
        history = await handle.fetch_history()

    replayer = Replayer(workflows=[AgentJobWorkflow, SchedulerWorkflow])
    replay_result = await replayer.replay_workflow(history)
    assert replay_result.replay_failure is None



@pytest.mark.asyncio
async def test_invalid_event_transitions_are_rejected_with_machine_readable_reasons(
    temporal_env, storage_env: Path
):
    """Invalid event transitions are rejected and change nothing."""
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120)
    # Step 0 is slow so the job is observably RUNNING when the first event
    # arrives.
    plan = fault_harness.FaultPlan(
        rules=(
            fault_harness.FaultRule(
                activity="decide_next_action",
                action=fault_harness.FAULT_SLEEP,
                step_number=0,
                delay_seconds=2.0,
            ),
        )
    )
    harness = fault_harness.Harness(
        scripts=_approval_scripts(job.job_id), plan=plan
    )
    ledger = fault_harness.EventLedger()
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=fault_harness.build_fake_activities(harness),
    ):
        handle = await temporal_env.client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        await _wait_for_activity(harness, "decide_next_action", 0)
        running = await handle.query(AgentJobWorkflow.get_state)
        assert running.status == STATUS_RUNNING

        # An approval event while RUNNING is an invalid transition.
        rejected = await fault_harness.submit_event(
            handle,
            _approval_event(
                job.job_id, f"{job.job_id}:approval:0", event_id="e-running"
            ),
            ledger=ledger,
        )
        assert (rejected.accepted, rejected.reason, rejected.status) == (
            False,
            "not_waiting_for_approval",
            STATUS_RUNNING,
        )

        state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
        approval_id = state.approval_id
        cases = [
            (
                _approval_event("other-job", approval_id, event_id="e-job"),
                "job_id_mismatch",
            ),
            (
                _approval_event(
                    job.job_id,
                    approval_id,
                    event_id="e-type",
                    event_type="OTHER",
                ),
                "unsupported_event_type",
            ),
            (
                _approval_event(
                    job.job_id, "wrong-approval", event_id="e-approval"
                ),
                "approval_id_mismatch",
            ),
            (
                _approval_event(
                    job.job_id,
                    approval_id,
                    event_id="e-decision",
                    decision="MAYBE",
                ),
                "invalid_decision",
            ),
        ]
        for event, reason in cases:
            record = await fault_harness.submit_event(handle, event, ledger=ledger)
            assert record.accepted is False
            assert record.reason == reason
            assert record.status == STATUS_WAITING_EVENT
            # A rejected event changes nothing.
            unchanged = await handle.query(AgentJobWorkflow.get_state)
            assert unchanged.status == STATUS_WAITING_EVENT
            assert unchanged.approval_result is None
            assert len(unchanged.completed_steps) == 1

        accepted = await fault_harness.submit_event(
            handle,
            _approval_event(job.job_id, approval_id, event_id="e-ok"),
            ledger=ledger,
        )
        assert (accepted.accepted, accepted.reason) == (True, "accepted")
        result = await asyncio.wait_for(handle.result(), timeout=30)

        late = await fault_harness.submit_event(
            handle,
            _approval_event(job.job_id, approval_id, event_id="e-late"),
            ledger=ledger,
        )

    assert result.status == STATUS_SUCCEEDED
    assert late.late is True
    assert ledger.reasons() == {
        "not_waiting_for_approval": 1,
        "job_id_mismatch": 1,
        "unsupported_event_type": 1,
        "approval_id_mismatch": 1,
        "invalid_decision": 1,
        "accepted": 1,
        "error": 1,
    }
    assert len(ledger.accepted) == 1
    assert len(ledger.late) == 1
    _assert_single_publication(storage_env, job.job_id)



def test_event_rejection_reasons_direct(monkeypatch):
    """Machine-readable rejection reasons and terminal immutability."""
    now = datetime.now(UTC)
    monkeypatch.setattr(workflows.workflow, "now", lambda: now)
    event = _approval_event("job-1", "job-1:approval:0")

    uninitialized = AgentJobWorkflow()
    ack = uninitialized.submit_event(event)
    assert (ack.accepted, ack.reason, ack.status) == (
        False,
        "not_initialized",
        STATUS_QUEUED,
    )

    # A terminal state never changes and rejects every event.
    for terminal_status in sorted(TERMINAL_STATUSES):
        terminal = _workflow_with_state(terminal_status)
        ack = terminal.submit_event(event)
        assert (ack.accepted, ack.reason, ack.status) == (
            False,
            "job_terminal",
            terminal_status,
        )
        assert terminal._state.status == terminal_status

    # An event at or after the deadline is rejected without changing state.
    expired = _workflow_with_state(
        STATUS_WAITING_EVENT, deadline_at=now - timedelta(seconds=1)
    )
    ack = expired.submit_event(event)
    assert (ack.accepted, ack.reason) == (False, "deadline_expired")
    assert expired._state.status == STATUS_WAITING_EVENT
    assert expired._approval_result is None
    assert expired._state.processed_event_ids == []

    # Invalid transitions raise a machine-readable error and change nothing.
    queued = _workflow_with_state(STATUS_QUEUED)
    with pytest.raises(
        RuntimeError, match="invalid state transition QUEUED -> SUCCEEDED"
    ):
        queued._transition(STATUS_SUCCEEDED)
    assert queued._state.status == STATUS_QUEUED

    done = _workflow_with_state(STATUS_SUCCEEDED)
    with pytest.raises(
        RuntimeError, match="cannot transition from terminal status SUCCEEDED"
    ):
        done._transition(STATUS_FAILED)
    with pytest.raises(
        RuntimeError, match="cannot transition from terminal status SUCCEEDED"
    ):
        done._finish(STATUS_FAILED)
    assert done._state.status == STATUS_SUCCEEDED



@pytest.mark.asyncio
async def test_logs_correlate_job_step_attempt_and_event(
    temporal_env, storage_env: Path, caplog
):
    """Workflow and Activity logs correlate job, step, attempt and event."""
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120)
    harness = fault_harness.Harness(scripts=_approval_scripts(job.job_id))
    ledger = fault_harness.EventLedger()
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    with (
        caplog.at_level(logging.INFO, logger="temporalio.workflow"),
        caplog.at_level(logging.INFO, logger="temporalio.activity"),
    ):
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=fault_harness.build_fake_activities(harness),
        ):
            handle = await temporal_env.client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            await fault_harness.submit_event(
                handle,
                _approval_event(job.job_id, state.approval_id, event_id="log-1"),
                ledger=ledger,
            )
            result = await asyncio.wait_for(handle.result(), timeout=30)

    assert result.status == STATUS_SUCCEEDED

    workflow_payloads = _workflow_logs(caplog)
    assert workflow_payloads
    for item in workflow_payloads:
        assert item["component"] == "workflow"
        assert item["job_id"] == job.job_id
        assert item["tenant_id"] == "tenant-test"
        assert isinstance(item["step_number"], int)
        assert item["workflow_id"] == job.job_id
        assert item["workflow_run_id"]

    by_event: dict[str, list[dict]] = {}
    for item in workflow_payloads:
        by_event.setdefault(item["event"], []).append(item)

    received = by_event["event_received"][0]
    assert received["event_id"] == "log-1"
    assert received["event_type"] == EVENT_APPROVAL_RESPONSE
    assert received["approval_id"] == state.approval_id
    assert received["accepted"] is True
    assert received["reason"] == "accepted"
    assert received["status"] == STATUS_WAITING_EVENT
    assert received["step_number"] == 0

    for item in by_event["state_transition"]:
        assert item["from_status"] and item["to_status"]
        assert item["status"] == item["to_status"]
        assert item["job_id"] == job.job_id

    activity_payloads = _activity_logs(caplog)
    assert activity_payloads
    for item in activity_payloads:
        assert item["component"] == "activity"
        assert item["job_id"] == job.job_id
        assert item["tenant_id"] == "tenant-test"
        assert isinstance(item["step_number"], int)
        assert item["attempt"] == 1
        assert item["activity_id"]
        assert item["workflow_id"] == job.job_id
    assert {item["activity"] for item in activity_payloads} >= {
        "save_draft",
        "save_final_report",
        "publish_report",
    }

    # No draft/report content or question text is logged.
    assert "Draft report body" not in caplog.text
    assert job.question not in caplog.text

