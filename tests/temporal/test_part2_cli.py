"""Part 2 CLI tests: event submission and cancellation.

These tests use the ephemeral ``WorkflowEnvironment`` fixture and the
deterministic fake Activities from ``fault_harness``. They exercise the real
CLI (``starter.main``) against the ephemeral Temporal server. No LLM, API key
or OpenViking corpus is required.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import fault_harness
import pytest
from temporalio.client import WorkflowExecutionStatus, WorkflowFailureError
from temporalio.exceptions import is_cancelled_exception
from temporalio.worker import Worker

from openviking_agent.temporal import starter
from openviking_agent.temporal.models import (
    DECISION_APPROVED,
    DECISION_REJECTED,
    ERROR_APPROVAL_REJECTED,
    ERROR_CANCELLED,
    EVENT_APPROVAL_RESPONSE,
    STATUS_CANCELLED,
    STATUS_FAILED,
    STATUS_SUCCEEDED,
    STATUS_WAITING_EVENT,
)
from openviking_agent.temporal.scheduler import (
    SchedulerConfig,
    SchedulerWorkflow,
    ensure_scheduler,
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


def _set_cli_address(monkeypatch, temporal_env) -> None:
    monkeypatch.setenv("TEMPORAL_ADDRESS", fault_harness.env_address(temporal_env))


@pytest.mark.asyncio
async def test_cli_event_accept_reject_duplicate_and_late(
    temporal_env, storage_env: Path, monkeypatch, capsys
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
    _set_cli_address(monkeypatch, temporal_env)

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
        assert approval_id == f"{job.job_id}:approval:0"

        # Rejected: wrong approval id.
        code = await starter.main(
            [
                "event",
                job.job_id,
                "--event-type",
                EVENT_APPROVAL_RESPONSE,
                "--approval-id",
                "wrong-approval",
                "--decision",
                DECISION_APPROVED,
                "--event-id",
                "e-reject",
            ]
        )
        assert code == 1
        output = capsys.readouterr().out
        assert "accepted: false" in output
        assert "reason: approval_id_mismatch" in output
        assert "status: WAITING_EVENT" in output

        # Accepted.
        code = await starter.main(
            [
                "event",
                job.job_id,
                "--event-type",
                EVENT_APPROVAL_RESPONSE,
                "--approval-id",
                approval_id,
                "--decision",
                DECISION_APPROVED,
                "--event-id",
                "e-accept",
            ]
        )
        assert code == 0
        output = capsys.readouterr().out
        assert "accepted: true" in output
        assert "reason: accepted" in output
        assert "status: WAITING_EVENT" in output

        await _wait_for_activity(harness, "decide_next_action", 1)

        # Duplicate: same event_id, same job.
        code = await starter.main(
            [
                "event",
                job.job_id,
                "--event-type",
                EVENT_APPROVAL_RESPONSE,
                "--approval-id",
                approval_id,
                "--decision",
                DECISION_APPROVED,
                "--event-id",
                "e-accept",
            ]
        )
        assert code == 1
        output = capsys.readouterr().out
        assert "accepted: false" in output
        assert "reason: duplicate_event" in output

        # Cancel while running.
        code = await starter.main(["cancel", job.job_id, "--reason", "cli cancel"])
        assert code == 0
        output = capsys.readouterr().out
        assert "cancel_requested: true" in output
        assert "cancel_reason: cli cancel" in output

        with pytest.raises(WorkflowFailureError) as exc_info:
            await asyncio.wait_for(handle.result(), timeout=30)
        description = await handle.describe()

    assert is_cancelled_exception(exc_info.value.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED

    # Late event after cancellation: the workflow is closed, so the update
    # is rejected by the server and no publication is created.
    code = await starter.main(
        [
            "event",
            job.job_id,
            "--event-type",
            EVENT_APPROVAL_RESPONSE,
            "--approval-id",
            approval_id,
            "--decision",
            DECISION_APPROVED,
            "--event-id",
            "e-late",
        ]
    )
    assert code == 2
    assert "error:" in capsys.readouterr().err

    code = await starter.main(["status", job.job_id])
    assert code == 0
    output = capsys.readouterr().out
    assert "status: CANCELLED" in output
    assert "workflow_status: CANCELED" in output
    assert "error: cancelled" in output

    assert (
        fault_harness.filter_records(
            harness.recorder.events, activity="publish_report"
        )
        == []
    )



@pytest.mark.asyncio
async def test_cli_event_rejected_decision_fails_job(
    temporal_env, storage_env: Path, monkeypatch, capsys
):
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120)
    harness = fault_harness.Harness(scripts=_approval_scripts(job.job_id))
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)
    _set_cli_address(monkeypatch, temporal_env)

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

        # Invalid decision is rejected by the Workflow, not argparse.
        code = await starter.main(
            [
                "event",
                "--job-id",
                job.job_id,
                "--approval-id",
                approval_id,
                "--decision",
                "MAYBE",
                "--event-id",
                "e-invalid",
            ]
        )
        assert code == 1
        output = capsys.readouterr().out
        assert "accepted: false" in output
        assert "reason: invalid_decision" in output

        # Rejection via --job-id field is accepted.
        code = await starter.main(
            [
                "event",
                "--job-id",
                job.job_id,
                "--event-type",
                EVENT_APPROVAL_RESPONSE,
                "--approval-id",
                approval_id,
                "--decision",
                DECISION_REJECTED,
                "--event-id",
                "e-reject",
                "--reason",
                "not good",
            ]
        )
        assert code == 0
        output = capsys.readouterr().out
        assert "accepted: true" in output
        assert "reason: accepted" in output

        result = await asyncio.wait_for(handle.result(), timeout=30)

    assert result.status == STATUS_FAILED
    assert result.error == ERROR_APPROVAL_REJECTED
    assert result.rejection_reason == "not good"



@pytest.mark.asyncio
async def test_cli_cancel_queued_and_unknown(
    temporal_env, storage_env: Path, monkeypatch, capsys
):
    job = fault_harness.make_job(deadline_seconds=120)
    harness = fault_harness.Harness()
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)
    _set_cli_address(monkeypatch, temporal_env)

    handle = await temporal_env.client.start_workflow(
        AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
    )

    code = await starter.main(["cancel", job.job_id, "--reason", "queued cancel"])
    assert code == 0
    output = capsys.readouterr().out
    assert "cancel_requested: true" in output
    assert "cancel_reason: queued cancel" in output

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=fault_harness.build_fake_activities(harness),
    ):
        with pytest.raises(WorkflowFailureError) as exc_info:
            await asyncio.wait_for(handle.result(), timeout=30)
        description = await handle.describe()

    assert is_cancelled_exception(exc_info.value.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED
    assert harness.recorder.events == []

    # Repeated cancel is idempotent and reports the closed terminal.
    code = await starter.main(["cancel", job.job_id])
    assert code == 0
    output = capsys.readouterr().out
    assert "cancel_requested: false" in output
    assert "status: CANCELLED" in output

    code = await starter.main(["cancel", "missing-job-id"])
    assert code == 1
    assert "error:" in capsys.readouterr().err



@pytest.mark.asyncio
async def test_cli_cancel_after_terminal(
    temporal_env, storage_env: Path, monkeypatch, capsys
):
    job = fault_harness.make_job(deadline_seconds=120)
    harness = fault_harness.Harness(scripts=_complete_scripts(job.job_id))
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)
    _set_cli_address(monkeypatch, temporal_env)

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

    code = await starter.main(["cancel", job.job_id])
    assert code == 0
    output = capsys.readouterr().out
    assert "cancel_requested: false" in output
    assert "status: SUCCEEDED" in output

    # Terminal state is unchanged.
    code = await starter.main(["status", job.job_id])
    assert code == 0
    output = capsys.readouterr().out
    assert "status: SUCCEEDED" in output
    assert "publication:" in output



@pytest.mark.asyncio
async def test_cli_cancel_while_waiting_and_late_approval(
    temporal_env, storage_env: Path, monkeypatch, capsys
):
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120)
    harness = fault_harness.Harness(scripts=_approval_scripts(job.job_id))
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)
    _set_cli_address(monkeypatch, temporal_env)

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

        code = await starter.main(["cancel", job.job_id, "--reason", "waiting"])
        assert code == 0
        output = capsys.readouterr().out
        assert "cancel_requested: true" in output

        with pytest.raises(WorkflowFailureError) as exc_info:
            await asyncio.wait_for(handle.result(), timeout=30)
        description = await handle.describe()

    assert is_cancelled_exception(exc_info.value.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED

    # Late approval after cancellation is rejected and the terminal state
    # is unchanged.
    code = await starter.main(
        [
            "event",
            job.job_id,
            "--event-type",
            EVENT_APPROVAL_RESPONSE,
            "--approval-id",
            approval_id,
            "--decision",
            DECISION_APPROVED,
            "--event-id",
            "e-late",
        ]
    )
    assert code == 2
    assert "error:" in capsys.readouterr().err

    code = await starter.main(["status", job.job_id])
    assert code == 0
    output = capsys.readouterr().out
    assert "status: CANCELLED" in output
    assert "error: cancelled" in output

    assert (
        fault_harness.filter_records(
            harness.recorder.events, activity="publish_report"
        )
        == []
    )



@pytest.mark.asyncio
async def test_cli_cancel_while_running(
    temporal_env, storage_env: Path, monkeypatch, capsys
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
    _set_cli_address(monkeypatch, temporal_env)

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

        code = await starter.main(["cancel", job.job_id, "--reason", "running"])
        assert code == 0
        output = capsys.readouterr().out
        assert "cancel_requested: true" in output

        with pytest.raises(WorkflowFailureError) as exc_info:
            await asyncio.wait_for(handle.result(), timeout=30)
        description = await handle.describe()

    assert is_cancelled_exception(exc_info.value.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED
    assert (
        fault_harness.filter_records(
            harness.recorder.events, activity="publish_report"
        )
        == []
    )



@pytest.mark.asyncio
async def test_get_status_returns_cancelled_result(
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
        await handle.cancel(reason="waiting")
        with pytest.raises(WorkflowFailureError):
            await asyncio.wait_for(handle.result(), timeout=30)

    status = await starter.get_status(temporal_env.client, job.job_id)
    assert status.status == STATUS_CANCELLED
    assert status.error == ERROR_CANCELLED

