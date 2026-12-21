"""Part 2 event-driven lifecycle, deadline and cancellation tests.

These tests use the ephemeral ``WorkflowEnvironment`` fixture and the
deterministic fake Activities from ``fault_harness``. No LLM, API key or
OpenViking corpus is required.
"""

from __future__ import annotations

import asyncio
import json
import logging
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

from openviking_agent.temporal.models import (
    DECISION_APPROVED,
    ERROR_CANCELLED,
    ERROR_DEADLINE_EXPIRED,
    EVENT_APPROVAL_RESPONSE,
    STATUS_CANCELLED,
    STATUS_QUEUED,
    STATUS_RUNNING,
    STATUS_TIMED_OUT,
    STATUS_WAITING_EVENT,
    ApprovalEvent,
)
from openviking_agent.temporal.workflows import AgentJobWorkflow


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


def _workflow_logs(caplog) -> list[dict]:
    payloads: list[dict] = []
    for record in caplog.records:
        if record.name != "temporalio.workflow":
            continue
        try:
            payloads.append(json.loads(record.getMessage()))
        except json.JSONDecodeError:
            continue
    return payloads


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


@pytest.mark.asyncio
async def test_queue_time_counts_toward_deadline(
    temporal_env, storage_env: Path
):
    job = fault_harness.make_job(deadline_seconds=0.5)
    harness = fault_harness.Harness()
    task_queue = fault_harness.unique_task_queue()

    # Start the Workflow with no Worker polling the task queue, so the job
    # waits in the queue past its absolute deadline.
    handle = await temporal_env.client.start_workflow(
        AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
    )
    await asyncio.sleep(1.0)

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow],
        activities=fault_harness.build_fake_activities(harness),
    ):
        result = await asyncio.wait_for(handle.result(), timeout=30)

    assert result.status == STATUS_TIMED_OUT
    assert result.error == ERROR_DEADLINE_EXPIRED
    assert result.steps_completed == 0
    assert result.publication is None
    assert harness.recorder.events == []


@pytest.mark.asyncio
async def test_approval_wait_times_out_at_deadline(
    temporal_env, storage_env: Path
):
    job = fault_harness.make_job(require_approval=True, deadline_seconds=1.0)
    harness = fault_harness.Harness(scripts=_approval_scripts(job.job_id))
    task_queue = fault_harness.unique_task_queue()

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow],
        activities=fault_harness.build_fake_activities(harness),
    ):
        handle = await temporal_env.client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
        assert state.approval_id == f"{job.job_id}:approval:0"
        result = await asyncio.wait_for(handle.result(), timeout=30)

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


@pytest.mark.asyncio
async def test_cancel_while_queued(
    temporal_env, storage_env: Path, caplog
):
    job = fault_harness.make_job(deadline_seconds=120)
    harness = fault_harness.Harness()
    task_queue = fault_harness.unique_task_queue()

    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        handle = await temporal_env.client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        await handle.cancel(reason="cancel queued")
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow],
            activities=fault_harness.build_fake_activities(harness),
        ):
            with pytest.raises(WorkflowFailureError) as exc_info:
                await asyncio.wait_for(handle.result(), timeout=30)
            description = await handle.describe()

    assert is_cancelled_exception(exc_info.value.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED
    assert harness.recorder.events == []

    payloads = _workflow_logs(caplog)
    transitions = [
        (item["from_status"], item["to_status"])
        for item in payloads
        if item["event"] == "state_transition"
    ]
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

    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow],
            activities=fault_harness.build_fake_activities(harness),
        ):
            handle = await temporal_env.client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            await _wait_for_activity(harness, "decide_next_action", 0)
            await handle.cancel(reason="cancel running")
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

    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow],
            activities=fault_harness.build_fake_activities(harness),
        ):
            handle = await temporal_env.client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            assert state.approval_id == f"{job.job_id}:approval:0"
            await handle.cancel(reason="cancel waiting")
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

    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow],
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

    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            temporal_env.client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow],
            activities=fault_harness.build_fake_activities(harness),
        ):
            handle = await temporal_env.client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            await _wait_for_activity(harness, "publish_report", 0)
            await handle.cancel(reason="cancel publish")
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
    assert (STATUS_RUNNING, STATUS_CANCELLED) in transitions
    assert (STATUS_RUNNING, "SUCCEEDED") not in transitions
    finished = [item for item in payloads if item["event"] == "job_finished"]
    assert len(finished) == 1
    assert finished[0]["status"] == STATUS_CANCELLED


@pytest.mark.asyncio
async def test_cancel_after_terminal_does_not_change_state(
    temporal_env, storage_env: Path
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
    harness = fault_harness.Harness(scripts=scripts)
    task_queue = fault_harness.unique_task_queue()

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow],
        activities=fault_harness.build_fake_activities(harness),
    ):
        handle = await temporal_env.client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        result = await asyncio.wait_for(handle.result(), timeout=30)
        assert result.status == "SUCCEEDED"

        # A cancel request after the terminal state is a no-op at the server
        # (or an RPC error); it must not change the terminal state.
        try:
            await handle.cancel(reason="too late")
        except RPCError:
            pass
        description = await handle.describe()
        assert description.status == WorkflowExecutionStatus.COMPLETED
        result_again = await handle.result()
        assert result_again.status == "SUCCEEDED"


@pytest.mark.asyncio
async def test_cancelled_workflow_replays(
    temporal_env, storage_env: Path
):
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120)
    harness = fault_harness.Harness(scripts=_approval_scripts(job.job_id))
    task_queue = fault_harness.unique_task_queue()

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow],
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

    replayer = Replayer(workflows=[AgentJobWorkflow])
    replay_result = await replayer.replay_workflow(history)
    assert replay_result.replay_failure is None

