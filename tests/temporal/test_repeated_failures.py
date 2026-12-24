"""Scenario 4: repeated transient failure, bounded retries and permanent errors.

The fake Activities fail deterministically for a configured number of
attempts. The recorder counts how many times each Activity attempt actually
ran; the Workflow history shows the server-level retry attempt number and
retry state. A transient failure is retried with the configured exponential
backoff (1s, then 2s) up to ``TOOL_POLICY.retry_policy.maximum_attempts``; once
attempts are exhausted the Workflow ends terminal ``FAILED`` with a readable
reason. A permanent error is not retried at all.
"""

from __future__ import annotations

import asyncio
import itertools
import sqlite3
import time
from pathlib import Path

import fault_harness
import pytest
from temporalio.worker import Worker

from openviking_agent.temporal.models import (
    ACTIVITY_ERROR_CONFIGURATION,
    ACTIVITY_ERROR_INVALID_INPUT,
    ACTIVITY_ERROR_TOOL,
    STATUS_FAILED,
    STATUS_SUCCEEDED,
)
from openviking_agent.temporal.scheduler import (
    SchedulerConfig,
    SchedulerWorkflow,
    ensure_scheduler,
)
from openviking_agent.temporal.workflows import (
    RETRY_BACKOFF_COEFFICIENT,
    RETRY_INITIAL_INTERVAL,
    TOOL_POLICY,
    AgentJobWorkflow,
)


def _retry_gaps(
    records: list[fault_harness.ActivityRecord],
    *,
    activity: str,
    step_number: int,
) -> list[float]:
    """Wall-clock delay between each failed attempt and the next attempt."""
    failed = {
        record.attempt: record
        for record in fault_harness.filter_records(
            records,
            event="failed",
            activity=activity,
            step_number=step_number,
        )
    }
    started = {
        record.attempt: record
        for record in fault_harness.filter_records(
            records,
            event="started",
            activity=activity,
            step_number=step_number,
        )
    }
    gaps: list[float] = []
    for attempt in sorted(started):
        previous = failed.get(attempt - 1)
        if previous is None:
            continue
        gaps.append(started[attempt].timestamp - previous.timestamp)
    return gaps


def _assert_exponential_backoff_gaps(gaps: list[float]) -> None:
    initial = RETRY_INITIAL_INTERVAL.total_seconds()
    expected = [
        initial * (RETRY_BACKOFF_COEFFICIENT**index)
        for index in range(len(gaps))
    ]
    assert gaps, "expected at least one retry delay"
    for gap, delay in zip(gaps, expected, strict=True):
        # The delay is at least the configured backoff (small scheduler
        # tolerance) and bounded rather than unbounded.
        assert delay * 0.8 <= gap <= delay + 3.0, (gaps, expected)
    for previous, following in itertools.pairwise(gaps):
        assert following > previous


def _assert_no_publication(
    records: list[fault_harness.ActivityRecord], storage_env: Path
) -> None:
    assert fault_harness.filter_records(records, activity="publish_report") == []
    db_path = storage_env / "publications.db"
    if db_path.is_file():
        with sqlite3.connect(db_path) as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM publications"
            ).fetchone()[0]
        assert count == 0
    assert list((storage_env / "publications").glob("*.json")) == []


def _tool_then_complete_scripts(
    job_id: str, report: str = "The final answer."
) -> fault_harness.DecisionScripts:
    return fault_harness.DecisionScripts(
        [
            fault_harness.DecisionScript(
                job_id=job_id,
                step_number=0,
                action=fault_harness.SCRIPT_TOOL,
                tool_name="keyword_search",
                arguments={"query": "ozempic"},
            ),
            fault_harness.DecisionScript(
                job_id=job_id,
                step_number=1,
                action=fault_harness.SCRIPT_COMPLETE,
                report=report,
            ),
        ]
    )


@pytest.mark.asyncio
async def test_transient_failure_for_known_attempts_then_recovers(
    temporal_env, storage_env: Path
):
    job = fault_harness.make_job()
    harness = fault_harness.Harness(
        scripts=_tool_then_complete_scripts(
            job.job_id, "Recovered after retries."
        ),
        plan=fault_harness.FaultPlan(
            (
                fault_harness.FaultRule(
                    activity="execute_tool",
                    action=fault_harness.FAULT_ERROR,
                    step_number=0,
                    fail_attempts=2,
                    error_type=ACTIVITY_ERROR_TOOL,
                    message="transient tool failure",
                    retryable=True,
                ),
            )
        ),
    )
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
        result = await asyncio.wait_for(handle.result(), timeout=60)
        history = await fault_harness.fetch_history_events(handle)

    assert result.status == STATUS_SUCCEEDED
    assert result.report == "Recovered after retries."
    assert result.publication is not None

    records = harness.recorder.events
    assert (
        fault_harness.attempt_numbers(
            records, activity="execute_tool", step_number=0
        )
        == [1, 2, 3]
    )
    failed = fault_harness.filter_records(
        records, event="failed", activity="execute_tool", step_number=0
    )
    assert [record.attempt for record in failed] == [1, 2]
    assert (
        fault_harness.attempt_numbers(
            records,
            activity="execute_tool",
            step_number=0,
            event="completed",
        )
        == [3]
    )
    # The Activity input (including the tool name/arguments) is identical on
    # every retry of the same logical step.
    started = fault_harness.filter_records(
        records, event="started", activity="execute_tool", step_number=0
    )
    assert len({record.data["input_json"] for record in started}) == 1

    # The configured exponential backoff (1s, then 2s) is applied.
    gaps = _retry_gaps(records, activity="execute_tool", step_number=0)
    assert len(gaps) == 2
    _assert_exponential_backoff_gaps(gaps)

    # Temporal history: one Activity Execution, server attempt number 3 with
    # the previous attempt's failure carried on the Started event.
    summary = fault_harness.summarize_activity_history(history)
    tool_history = fault_harness.select_history_events(
        summary, activity_type="execute_tool"
    )
    assert [entry.event for entry in tool_history] == [
        "scheduled",
        "started",
        "completed",
    ]
    assert tool_history[1].attempt == 3
    assert tool_history[1].last_failure_type == ACTIVITY_ERROR_TOOL
    assert tool_history[1].last_failure_message == "transient tool failure"


@pytest.mark.asyncio
async def test_repeated_transient_failure_exhausts_retries_and_fails_clearly(
    temporal_env, storage_env: Path
):
    job = fault_harness.make_job()
    harness = fault_harness.Harness(
        scripts=_tool_then_complete_scripts(job.job_id),
        plan=fault_harness.FaultPlan(
            (
                fault_harness.FaultRule(
                    activity="execute_tool",
                    action=fault_harness.FAULT_ERROR,
                    step_number=0,
                    error_type=ACTIVITY_ERROR_TOOL,
                    message="tool backend unavailable",
                    retryable=True,
                ),
            )
        ),
    )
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
        result = await asyncio.wait_for(handle.result(), timeout=60)
        final_state = await handle.query(AgentJobWorkflow.get_state)
        history = await fault_harness.fetch_history_events(handle)

    maximum_attempts = TOOL_POLICY.retry_policy.maximum_attempts
    assert maximum_attempts == 3

    # Terminal status with a clear, readable failure reason.
    expected_error = (
        "activity_failed:execute_tool:ToolError: tool backend unavailable"
    )
    assert result.status == STATUS_FAILED
    assert result.error == expected_error
    assert result.publication is None
    assert result.steps_completed == 0
    assert final_state.status == STATUS_FAILED
    assert final_state.error == expected_error

    records = harness.recorder.events
    # The Activity ran exactly maximum_attempts times and no further attempt
    # was made after the bound.
    assert (
        fault_harness.attempt_numbers(
            records, activity="execute_tool", step_number=0
        )
        == list(range(1, maximum_attempts + 1))
    )
    failed = fault_harness.filter_records(
        records, event="failed", activity="execute_tool", step_number=0
    )
    assert [record.attempt for record in failed] == [1, 2, 3]
    assert all(
        record.data["error_type"] == ACTIVITY_ERROR_TOOL
        and record.data["retryable"] is True
        for record in failed
    )
    assert (
        fault_harness.attempt_numbers(
            records,
            activity="execute_tool",
            step_number=0,
            event="completed",
        )
        == []
    )

    # Bounded retries with the configured exponential delays were applied.
    gaps = _retry_gaps(records, activity="execute_tool", step_number=0)
    assert len(gaps) == maximum_attempts - 1
    _assert_exponential_backoff_gaps(gaps)

    # Temporal history: retries exhausted, terminal failure recorded.
    summary = fault_harness.summarize_activity_history(history)
    tool_history = fault_harness.select_history_events(
        summary, activity_type="execute_tool"
    )
    assert [entry.event for entry in tool_history] == [
        "scheduled",
        "started",
        "failed",
    ]
    started_entry = tool_history[1]
    assert started_entry.attempt == maximum_attempts
    assert started_entry.last_failure_type == ACTIVITY_ERROR_TOOL
    assert started_entry.last_failure_message == "tool backend unavailable"
    failed_entry = tool_history[2]
    assert failed_entry.failure_type == ACTIVITY_ERROR_TOOL
    assert failed_entry.failure_message == "tool backend unavailable"
    assert failed_entry.retry_state == "RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED"

    # No publication side effect happened.
    _assert_no_publication(records, storage_env)


@pytest.mark.parametrize(
    ("activity_name", "error_type", "message", "tool_step"),
    [
        (
            "decide_next_action",
            ACTIVITY_ERROR_CONFIGURATION,
            "Missing environment variable(s): MODEL.",
            False,
        ),
        (
            "execute_tool",
            ACTIVITY_ERROR_INVALID_INPUT,
            "Unknown tool: not_a_tool",
            True,
        ),
    ],
)
@pytest.mark.asyncio
async def test_permanent_error_is_not_retried(
    temporal_env,
    storage_env: Path,
    activity_name: str,
    error_type: str,
    message: str,
    tool_step: bool,
):
    job = fault_harness.make_job()
    scripts = _tool_then_complete_scripts(job.job_id) if tool_step else None
    harness = fault_harness.Harness(
        scripts=scripts or fault_harness.DecisionScripts(),
        plan=fault_harness.FaultPlan(
            (
                fault_harness.FaultRule(
                    activity=activity_name,
                    action=fault_harness.FAULT_ERROR,
                    error_type=error_type,
                    message=message,
                    retryable=False,
                ),
            )
        ),
    )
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
        started_at = time.monotonic()
        result = await asyncio.wait_for(handle.result(), timeout=30)
        elapsed = time.monotonic() - started_at
        history = await fault_harness.fetch_history_events(handle)

    assert result.status == STATUS_FAILED
    assert result.error == (
        f"activity_failed:{activity_name}:{error_type}: {message}"
    )
    assert result.publication is None

    records = harness.recorder.events
    # A permanent error ends the Activity after exactly one attempt.
    assert (
        fault_harness.attempt_numbers(records, activity=activity_name) == [1]
    )
    failed = fault_harness.filter_records(
        records, event="failed", activity=activity_name
    )
    assert len(failed) == 1
    assert failed[0].attempt == 1
    assert failed[0].data["error_type"] == error_type
    assert failed[0].data["retryable"] is False
    # No retry backoff was waited.
    assert elapsed < 3.0

    summary = fault_harness.summarize_activity_history(history)
    entries = fault_harness.select_history_events(
        summary, activity_type=activity_name
    )
    assert [entry.event for entry in entries] == [
        "scheduled",
        "started",
        "failed",
    ]
    assert entries[1].attempt == 1
    assert entries[2].failure_type == error_type
    assert entries[2].failure_message == message
    assert entries[2].retry_state == "RETRY_STATE_NON_RETRYABLE_FAILURE"

    _assert_no_publication(records, storage_env)

