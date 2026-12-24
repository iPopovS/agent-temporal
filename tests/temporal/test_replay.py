"""Completed Activity results in Temporal history are reused on replay."""

from __future__ import annotations

import asyncio
from pathlib import Path

import fault_harness
import pytest
from temporalio.worker import Replayer, Worker

from openviking_agent.temporal.models import STATUS_SUCCEEDED
from openviking_agent.temporal.scheduler import (
    SchedulerConfig,
    SchedulerWorkflow,
    ensure_scheduler,
)
from openviking_agent.temporal.workflows import AgentJobWorkflow


@pytest.mark.asyncio
async def test_completed_activity_results_are_reused_on_replay(
    temporal_env, storage_env: Path
):
    job = fault_harness.make_job()
    harness = fault_harness.Harness(
        scripts=fault_harness.DecisionScripts(
            [
                fault_harness.DecisionScript(
                    job_id=job.job_id,
                    step_number=0,
                    action=fault_harness.SCRIPT_TOOL,
                    tool_name="keyword_search",
                    arguments={"query": "ozempic"},
                ),
                fault_harness.DecisionScript(
                    job_id=job.job_id,
                    step_number=1,
                    action=fault_harness.SCRIPT_COMPLETE,
                    report="Replayed answer.",
                ),
            ]
        )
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
        result = await asyncio.wait_for(handle.result(), timeout=30)
        history = await handle.fetch_history()

    assert result.status == STATUS_SUCCEEDED
    records_before = [
        (record.activity, record.step_number, record.attempt, record.event)
        for record in harness.recorder.events
    ]
    # Each logical Activity ran exactly once in the original execution.
    assert (
        fault_harness.attempt_numbers(
            harness.recorder.events,
            activity="decide_next_action",
            step_number=0,
        )
        == [1]
    )
    assert (
        fault_harness.attempt_numbers(
            harness.recorder.events, activity="execute_tool", step_number=0
        )
        == [1]
    )
    assert (
        fault_harness.attempt_numbers(
            harness.recorder.events,
            activity="decide_next_action",
            step_number=1,
        )
        == [1]
    )
    assert (
        fault_harness.attempt_numbers(
            harness.recorder.events, activity="publish_report", step_number=1
        )
        == [1]
    )

    # Replaying the recorded history against the unchanged Workflow succeeds
    # deterministically: every completed Activity result is read from history
    # rather than computed again (the fake Activities are not invoked during
    # replay and the recorder does not change).
    replayer = Replayer(workflows=[AgentJobWorkflow, SchedulerWorkflow])
    replay_result = await replayer.replay_workflow(history)
    assert replay_result.replay_failure is None
    assert [
        (record.activity, record.step_number, record.attempt, record.event)
        for record in harness.recorder.events
    ] == records_before

    # History schedules each logical Activity once (decide twice: step 0 and
    # step 1); no completed step was scheduled or executed again.
    summary = fault_harness.summarize_activity_history(history.events)
    scheduled = fault_harness.select_history_events(summary, event="scheduled")
    assert [entry.activity_type for entry in scheduled] == [
        "decide_next_action",
        "execute_tool",
        "decide_next_action",
        "save_final_report",
        "publish_report",
    ]
