"""Scenarios 1 and 2: real Worker termination and automatic recovery.

Scenario 1 (between steps, no approval/event input): step 0 completes and is
durably recorded in Temporal history; Worker 1 is stopped before step 1 starts;
Worker 2 starts on the same task queue, replays the existing Workflow from
history and executes step 1. Step 0 is not repeated. The harness never sends
an approval response, update or signal, never modifies job state, never
restarts the Workflow and never resubmits the job; the only action is
stopping/starting Workers on the same task queue.

Scenario 2 (during an Activity): a real Worker process runs a controllably
slow tool Activity and is hard-killed while the attempt is running; a
replacement Worker process starts on the same task queue. Temporal's
configured Start-To-Close timeout detects the lost attempt and retries it.
The lost attempt's external outcome is uncertain, so the computation may (and
here does) repeat; only the completed result recorded in history is applied.
"""

from __future__ import annotations

import asyncio
import time
from datetime import timedelta
from pathlib import Path

import fault_harness
import pytest
from temporalio.worker import Worker

from openviking_agent.temporal.models import (
    ACTION_CALL_TOOL,
    ACTION_COMPLETE,
    STATUS_SUCCEEDED,
)
from openviking_agent.temporal.scheduler import (
    SchedulerConfig,
    SchedulerWorkflow,
    ensure_scheduler,
)
from openviking_agent.temporal.workflows import TOOL_POLICY, AgentJobWorkflow


async def _stop_worker(worker: Worker, task: asyncio.Task) -> None:
    if not task.done():
        await worker.shutdown()
    await task


@pytest.mark.asyncio
async def test_worker_terminated_between_steps_resumes_without_approval_event(
    temporal_env, storage_env: Path
):
    job = fault_harness.make_job()
    assert job.require_approval is False
    scripts = fault_harness.DecisionScripts(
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
                report="Between-steps answer.",
            ),
        ]
    )
    recorder = fault_harness.EventRecorder()
    # Worker 1 runs in the two normal Temporal task-queue roles on the same
    # task queue: a workflow-task Worker and an activity-task Worker. The
    # step-0 tool Activity is controllably slow so the test can stop the
    # workflow-task role while step 0 is in flight; Temporal then cannot run
    # the workflow task that would schedule step 1 until Worker 2 is running.
    worker_1_activity = fault_harness.Harness(
        scripts=scripts,
        plan=fault_harness.FaultPlan(
            (
                fault_harness.FaultRule(
                    activity="execute_tool",
                    action=fault_harness.FAULT_SLEEP,
                    step_number=0,
                    attempt=1,
                    delay_seconds=2.0,
                ),
            )
        ),
        recorder=recorder,
        label="worker-1",
    )
    worker_2 = fault_harness.Harness(
        scripts=scripts, recorder=recorder, label="worker-2"
    )
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    workflow_worker = Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        identity="worker-1-workflow",
        sticky_queue_schedule_to_start_timeout=timedelta(seconds=1),
    )
    activity_worker = Worker(
        temporal_env.client,
        task_queue=task_queue,
        activities=fault_harness.build_fake_activities(worker_1_activity),
        identity="worker-1",
    )
    workflow_task = asyncio.create_task(workflow_worker.run())
    activity_task = asyncio.create_task(activity_worker.run())
    try:
        handle = await temporal_env.client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )

        async def tool_started():
            return fault_harness.filter_records(
                recorder.events,
                event="started",
                activity="execute_tool",
                step_number=0,
                label="worker-1",
            )

        await fault_harness.wait_until(
            tool_started,
            timeout=30,
            description="step 0 execute_tool running on worker-1",
        )

        # Stop Worker 1's workflow-task role while step 0 is still running and
        # no workflow task is in flight. The Workflow cannot process the next
        # workflow task (which would schedule step 1) until a workflow-capable
        # Worker polls the task queue again.
        await _stop_worker(workflow_worker, workflow_task)
        assert (
            fault_harness.filter_records(
                recorder.events,
                event="completed",
                activity="execute_tool",
                step_number=0,
            )
            == []
        )

        # Step 0's result is completed by Worker 1's activity role and durably
        # recorded in Temporal history: ActivityTaskCompleted for execute_tool.
        async def step_0_durably_recorded():
            history = await fault_harness.fetch_history_events(handle)
            entries = fault_harness.summarize_activity_history(history)
            completed = fault_harness.select_history_events(
                entries, activity_type="execute_tool", event="completed"
            )
            return entries if completed else None

        history_before_worker_2 = await fault_harness.wait_until(
            step_0_durably_recorded,
            timeout=30,
            description="step 0 recorded in Temporal history",
        )
        # Evidence that step 0 is durable and step 1 has NOT started: only the
        # step-0 decision and tool were scheduled, both started with
        # identity=worker-1, and both completed. No save_final_report or
        # publish_report is scheduled yet and the step-1 decision is absent.
        scheduled_before = fault_harness.select_history_events(
            history_before_worker_2, event="scheduled"
        )
        assert [entry.activity_type for entry in scheduled_before] == [
            "decide_next_action",
            "execute_tool",
        ]
        started_before = fault_harness.select_history_events(
            history_before_worker_2, event="started"
        )
        assert [entry.identity for entry in started_before] == [
            "worker-1",
            "worker-1",
        ]
        completed_before = fault_harness.select_history_events(
            history_before_worker_2, event="completed"
        )
        assert [entry.activity_type for entry in completed_before] == [
            "decide_next_action",
            "execute_tool",
        ]

        # Stop Worker 1's activity role. Worker 1 is now fully stopped, no
        # Activity is in flight, step 0 is durable and step 1 has not started.
        await _stop_worker(activity_worker, activity_task)
    finally:
        await _stop_worker(workflow_worker, workflow_task)
        await _stop_worker(activity_worker, activity_task)

    # Worker 2 (one Worker with workflows and activities) starts on the same
    # task queue. It picks up the pending workflow task, replays the existing
    # Workflow from history (reusing step 0's recorded result) and runs step
    # 1. No approval event, update, signal or state change is sent.
    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=fault_harness.build_fake_activities(worker_2),
        identity="worker-2",
        sticky_queue_schedule_to_start_timeout=timedelta(seconds=1),
    ):
        result = await asyncio.wait_for(handle.result(), timeout=30)
        final_state = await handle.query(AgentJobWorkflow.get_state)
        history = await fault_harness.fetch_history_events(handle)

    assert result.status == STATUS_SUCCEEDED
    assert result.steps_completed == 2
    assert result.report == "Between-steps answer."
    assert result.publication is not None
    assert final_state.status == STATUS_SUCCEEDED
    assert [step.action for step in final_state.completed_steps] == [
        ACTION_CALL_TOOL,
        ACTION_COMPLETE,
    ]

    records = list(recorder.events)
    # Step 0 ran exactly once on Worker 1 and was not re-executed after the
    # restart: there are no worker-2 records for step 0 at all.
    assert fault_harness.filter_records(records, label="worker-2", step_number=0) == []
    for activity in ("decide_next_action", "execute_tool"):
        entries = fault_harness.filter_records(
            records, activity=activity, step_number=0
        )
        assert {(r.attempt, r.event, r.label) for r in entries} == {
            (1, "started", "worker-1"),
            (1, "completed", "worker-1"),
        }
    # Step 1 started only on Worker 2, once, without any approval/event input.
    assert fault_harness.filter_records(records, label="worker-1", step_number=1) == []
    step_1_records = fault_harness.filter_records(records, step_number=1)
    assert {record.label for record in step_1_records} == {"worker-2"}
    for activity in ("decide_next_action", "save_final_report", "publish_report"):
        assert (
            fault_harness.attempt_numbers(
                records, activity=activity, step_number=1
            )
            == [1]
        )

    # Temporal history evidence: one Scheduled event per logical Activity
    # (decide twice: step 0 and step 1); all attempts are 1; no failed or
    # timed-out attempts; step 0 Activities started with identity worker-1 and
    # step 1 Activities started only with identity worker-2.
    summary = fault_harness.summarize_activity_history(history)
    assert [
        entry
        for entry in summary
        if entry.event in ("failed", "timed_out", "canceled")
    ] == []
    scheduled_counts: dict[str, int] = {}
    for entry in fault_harness.select_history_events(summary, event="scheduled"):
        scheduled_counts[entry.activity_type] = (
            scheduled_counts.get(entry.activity_type, 0) + 1
        )
    assert scheduled_counts == {
        "decide_next_action": 2,
        "execute_tool": 1,
        "save_final_report": 1,
        "publish_report": 1,
    }
    started = fault_harness.select_history_events(summary, event="started")
    assert [
        (entry.activity_type, entry.attempt, entry.identity)
        for entry in started
    ] == [
        ("decide_next_action", 1, "worker-1"),
        ("execute_tool", 1, "worker-1"),
        ("decide_next_action", 1, "worker-2"),
        ("save_final_report", 1, "worker-2"),
        ("publish_report", 1, "worker-2"),
    ]


@pytest.mark.asyncio
async def test_worker_hard_killed_during_tool_activity_times_out_and_retries(
    temporal_env, tmp_path: Path
):
    work_root = tmp_path / "worker-storage"
    event_log = tmp_path / "events.jsonl"
    job = fault_harness.make_job()
    scripts = fault_harness.DecisionScripts(
        [
            fault_harness.DecisionScript(
                job_id=job.job_id,
                step_number=0,
                action=fault_harness.SCRIPT_TOOL,
                tool_name="read_file",
                arguments={
                    "uri": "viking://resources/multihoprag/doc/article.md"
                },
            ),
            fault_harness.DecisionScript(
                job_id=job.job_id,
                step_number=1,
                action=fault_harness.SCRIPT_COMPLETE,
                report="Recovered after Worker replacement.",
            ),
        ]
    )
    slow_tool = fault_harness.FaultRule(
        activity="execute_tool",
        action=fault_harness.FAULT_SLEEP,
        step_number=0,
        attempt=1,
        delay_seconds=60.0,
    )
    worker_1 = fault_harness.Harness(
        scripts=scripts,
        plan=fault_harness.FaultPlan((slow_tool,)),
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    worker_2 = fault_harness.Harness(
        scripts=scripts,
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-2",
    )
    config_1 = fault_harness.write_harness_config(
        tmp_path / "worker-1.json", worker_1
    )
    config_2 = fault_harness.write_harness_config(
        tmp_path / "worker-2.json", worker_2
    )
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)
    address = fault_harness.env_address(temporal_env)

    process_1 = fault_harness.spawn_worker_process(
        address=address,
        task_queue=task_queue,
        storage_root=work_root,
        config_path=config_1,
        label="worker-1",
    )
    process_2 = None
    try:
        handle = await temporal_env.client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )

        async def attempt_1_started():
            return fault_harness.filter_records(
                fault_harness.read_events(event_log),
                event="started",
                activity="execute_tool",
                step_number=0,
                attempt=1,
                label="worker-1",
            )

        await fault_harness.wait_until(
            attempt_1_started,
            timeout=60,
            description="slow execute_tool attempt 1 running on worker-1",
        )

        # Hard-kill the Worker process: no graceful shutdown and no Activity
        # completion are sent. The external call outcome of this lost attempt
        # is therefore uncertain.
        process_1.kill()
        await asyncio.to_thread(process_1.wait, 15)
        killed_at = time.monotonic()
        assert process_1.poll() is not None

        # Replacement Worker process on the same task queue.
        process_2 = fault_harness.spawn_worker_process(
            address=address,
            task_queue=task_queue,
            storage_root=work_root,
            config_path=config_2,
            label="worker-2",
        )

        result = await asyncio.wait_for(handle.result(), timeout=120)
        elapsed_after_kill = time.monotonic() - killed_at
        final_state = await handle.query(AgentJobWorkflow.get_state)
        history = await fault_harness.fetch_history_events(handle)
    finally:
        for process in (process_1, process_2):
            if process is not None and process.poll() is None:
                process.kill()
                await asyncio.to_thread(process.wait, 15)

    records = fault_harness.read_events(event_log)
    # The lost attempt started on worker-1 and never completed there.
    attempt_1 = fault_harness.filter_records(
        records, activity="execute_tool", step_number=0, attempt=1
    )
    assert [(r.event, r.label) for r in attempt_1] == [("started", "worker-1")]
    # Temporal retried the step; attempt 2 ran to completion on worker-2 with
    # the identical Activity input. The computation repeated (at-least-once),
    # so this test does not assert a single physical tool call.
    attempt_2 = fault_harness.filter_records(
        records, activity="execute_tool", step_number=0, attempt=2
    )
    assert [(r.event, r.label) for r in attempt_2] == [
        ("started", "worker-2"),
        ("completed", "worker-2"),
    ]
    assert attempt_1[0].data["input_json"] == attempt_2[0].data["input_json"]
    assert (
        fault_harness.attempt_numbers(
            records, activity="execute_tool", step_number=0
        )
        == [1, 2]
    )

    assert result.status == STATUS_SUCCEEDED
    assert result.report == "Recovered after Worker replacement."
    assert result.steps_completed == 2
    assert result.publication is not None
    assert final_state.status == STATUS_SUCCEEDED
    assert len(final_state.completed_steps) == 2

    # The completed step 0 decision was not repeated; step 1 ran on worker-2.
    decide_step_0 = fault_harness.filter_records(
        records, activity="decide_next_action", step_number=0
    )
    assert {record.label for record in decide_step_0} == {"worker-1"}
    assert (
        fault_harness.attempt_numbers(
            records, activity="decide_next_action", step_number=0
        )
        == [1]
    )
    assert {
        record.label
        for record in fault_harness.filter_records(
            records, activity="decide_next_action", step_number=1
        )
    } == {"worker-2"}

    # Temporal history: one Activity Execution for the tool step, retried to
    # attempt 2. The previous attempt's failure is the configured
    # Start-To-Close timeout, which is what detected the lost Worker attempt.
    summary = fault_harness.summarize_activity_history(history)
    tool_history = fault_harness.select_history_events(
        summary, activity_type="execute_tool"
    )
    assert [entry.event for entry in tool_history] == [
        "scheduled",
        "started",
        "completed",
    ]
    started_entry = tool_history[1]
    assert started_entry.attempt == 2
    assert started_entry.last_failure_timeout_type == (
        "TIMEOUT_TYPE_START_TO_CLOSE"
    )
    assert started_entry.last_failure_message == "activity StartToClose timeout"
    configured_timeout = TOOL_POLICY.start_to_close_timeout.total_seconds()
    assert configured_timeout == 30.0
    assert elapsed_after_kill >= configured_timeout - 2.0
    assert elapsed_after_kill < configured_timeout + 25.0



