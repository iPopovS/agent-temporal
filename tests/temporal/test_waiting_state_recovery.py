"""Waiting-state recovery: Worker replaced while waiting for an approval event.

This test is deliberately separate from the between-steps recovery scenario
(``test_worker_termination.py``). The job is created with
``require_approval=True``: step 0 ends with a ``REQUEST_APPROVAL`` decision and
a completed ``save_draft`` Activity, and the Workflow pauses at its durable
``wait_condition`` (``WAITING_EVENT``). Worker 1 is stopped while waiting and
Worker 2 starts on the same task queue. Only AFTER Worker 2 is running does the
harness deliver the job's normal external ``APPROVAL_RESPONSE`` update; that
event is the external input the job is waiting for, not a between-steps resume
trigger. The test verifies that the wait state, approval id and draft survive
Worker replacement, that step 0 is not repeated, and that the approval event
then resumes the job.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import fault_harness
import pytest
from temporalio.worker import Worker

from openviking_agent.temporal.models import (
    ACTION_COMPLETE,
    ACTION_REQUEST_APPROVAL,
    DECISION_APPROVED,
    EVENT_APPROVAL_RESPONSE,
    STATUS_SUCCEEDED,
    STATUS_WAITING_EVENT,
    ApprovalEvent,
)
from openviking_agent.temporal.scheduler import (
    SchedulerConfig,
    SchedulerWorkflow,
    ensure_scheduler,
)
from openviking_agent.temporal.workflows import AgentJobWorkflow


@pytest.mark.asyncio
async def test_worker_terminated_while_waiting_for_approval_preserves_wait_state(
    temporal_env, storage_env: Path
):
    job = fault_harness.make_job(require_approval=True)
    scripts = fault_harness.DecisionScripts(
        [
            fault_harness.DecisionScript(
                job_id=job.job_id,
                step_number=0,
                action=fault_harness.SCRIPT_REQUEST_APPROVAL,
                report="Draft report body",
            )
        ]
    )
    recorder = fault_harness.EventRecorder()
    worker_1 = fault_harness.Harness(
        scripts=scripts, recorder=recorder, label="worker-1"
    )
    worker_2 = fault_harness.Harness(
        scripts=scripts, recorder=recorder, label="worker-2"
    )
    task_queue = fault_harness.unique_task_queue()
    await ensure_scheduler(temporal_env.client, SchedulerConfig(), task_queue=task_queue)

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=fault_harness.build_fake_activities(worker_1),
        identity="worker-1",
    ):
        handle = await temporal_env.client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )

        async def waiting_after_step_0():
            state = await handle.query(AgentJobWorkflow.get_state)
            if (
                state.status == STATUS_WAITING_EVENT
                and len(state.completed_steps) == 1
            ):
                return state
            return None

        waiting_state = await fault_harness.wait_until(
            waiting_after_step_0,
            timeout=30,
            description="Workflow waiting for approval after step 0",
        )

    # Worker 1 is stopped while the Workflow waits for the approval event.
    # Step 0's decision and save_draft Activity are durably recorded.
    assert waiting_state.approval_id == f"{job.job_id}:approval:0"
    assert waiting_state.completed_steps[0].action == ACTION_REQUEST_APPROVAL
    assert waiting_state.completed_steps[0].result_ref == waiting_state.draft_uri
    assert waiting_state.draft_uri is not None
    assert fault_harness.uri_to_path(waiting_state.draft_uri).read_text(
        encoding="utf-8"
    ) == "Draft report body"
    assert fault_harness.filter_records(recorder.events, label="worker-2") == []
    assert {record.label for record in recorder.events} == {"worker-1"}
    assert (
        fault_harness.attempt_numbers(
            recorder.events, activity="save_draft", step_number=0
        )
        == [1]
    )

    async with Worker(
        temporal_env.client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=fault_harness.build_fake_activities(worker_2),
        identity="worker-2",
    ):
        async def waiting_after_restart():
            state = await handle.query(AgentJobWorkflow.get_state)
            if (
                state.status == STATUS_WAITING_EVENT
                and state.approval_id == waiting_state.approval_id
            ):
                return state
            return None

        resumed_state = await fault_harness.wait_until(
            waiting_after_restart,
            timeout=30,
            description="durable wait state preserved after Worker replacement",
        )
        assert resumed_state.draft_uri == waiting_state.draft_uri
        assert len(resumed_state.completed_steps) == 1
        # Worker 2 is running and has replayed the wait state, but no Activity
        # has run yet: the job is still waiting for its external event.
        assert fault_harness.filter_records(recorder.events, label="worker-2") == []

        # The approval response is delivered only now, after Worker 2 started;
        # it is the job's normal external input, not a between-steps trigger.
        ack = await handle.execute_update(
            AgentJobWorkflow.submit_event,
            ApprovalEvent(
                event_id="approval-1",
                job_id=job.job_id,
                event_type=EVENT_APPROVAL_RESPONSE,
                approval_id=resumed_state.approval_id,
                decision=DECISION_APPROVED,
            ),
        )
        assert ack.accepted is True
        result = await asyncio.wait_for(handle.result(), timeout=30)
        final_state = await handle.query(AgentJobWorkflow.get_state)
        history = await fault_harness.fetch_history_events(handle)

    assert result.status == STATUS_SUCCEEDED
    assert result.report == "Draft report body"
    assert result.steps_completed == 2
    assert result.publication is not None
    assert final_state.status == STATUS_SUCCEEDED
    assert [step.action for step in final_state.completed_steps] == [
        ACTION_REQUEST_APPROVAL,
        ACTION_COMPLETE,
    ]

    records = list(recorder.events)
    # Step 0 ran once on Worker 1 and was not re-executed after the restart.
    save_draft = fault_harness.filter_records(
        records, activity="save_draft", step_number=0
    )
    assert [(r.attempt, r.event, r.label) for r in save_draft] == [
        (1, "started", "worker-1"),
        (1, "completed", "worker-1"),
    ]
    decide_step_0 = fault_harness.filter_records(
        records, activity="decide_next_action", step_number=0
    )
    assert {(r.attempt, r.event, r.label) for r in decide_step_0} == {
        (1, "started", "worker-1"),
        (1, "completed", "worker-1"),
    }
    # Step 1 started only on Worker 2, after the approval event was delivered.
    step_1 = fault_harness.filter_records(records, step_number=1)
    assert {record.label for record in step_1} == {"worker-2"}
    for activity in ("decide_next_action", "save_final_report", "publish_report"):
        assert (
            fault_harness.attempt_numbers(
                records, activity=activity, step_number=1
            )
            == [1]
        )

    summary = fault_harness.summarize_activity_history(history)
    assert [
        entry
        for entry in summary
        if entry.event in ("failed", "timed_out", "canceled")
    ] == []
    scheduled = fault_harness.select_history_events(summary, event="scheduled")
    counts: dict[str, int] = {}
    for entry in scheduled:
        counts[entry.activity_type] = counts.get(entry.activity_type, 0) + 1
    assert counts == {
        "decide_next_action": 2,
        "save_draft": 1,
        "save_final_report": 1,
        "publish_report": 1,
    }
    started = fault_harness.select_history_events(summary, event="started")
    assert [entry.attempt for entry in started] == [1, 1, 1, 1, 1]


@pytest.mark.asyncio
async def test_worker_process_restart_while_waiting_preserves_wait_state_and_deadline(
    temporal_env, tmp_path: Path
):
    """Scenario 6: a real Worker process is killed while waiting for approval.

    The wait state, the absolute deadline and the correlation (``approval_id``,
    ``draft_uri``) survive the restart; the job resumes only after the normal
    approval event and step 0 is not repeated.
    """
    work_root = tmp_path / "worker-storage"
    event_log = tmp_path / "events.jsonl"
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120)
    scripts = fault_harness.DecisionScripts(
        [
            fault_harness.DecisionScript(
                job_id=job.job_id,
                step_number=0,
                action=fault_harness.SCRIPT_REQUEST_APPROVAL,
                report="Draft report body",
            )
        ]
    )
    worker_1 = fault_harness.Harness(
        scripts=scripts,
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

        async def waiting_after_step_0():
            state = await handle.query(AgentJobWorkflow.get_state)
            if (
                state.status == STATUS_WAITING_EVENT
                and len(state.completed_steps) == 1
            ):
                return state
            return None

        waiting_state = await fault_harness.wait_until(
            waiting_after_step_0,
            timeout=60,
            description="Workflow waiting for approval after step 0",
        )
        assert waiting_state.approval_id == f"{job.job_id}:approval:0"
        assert waiting_state.deadline_at == job.deadline_at
        assert waiting_state.draft_uri is not None
        assert waiting_state.completed_steps[0].action == ACTION_REQUEST_APPROVAL
        assert (
            waiting_state.completed_steps[0].result_ref
            == waiting_state.draft_uri
        )
        assert fault_harness.uri_to_path(waiting_state.draft_uri).read_text(
            encoding="utf-8"
        ) == "Draft report body"

        # Hard-kill Worker 1 while the Workflow waits for the approval event.
        process_1.kill()
        await asyncio.to_thread(process_1.wait, 15)
        assert process_1.poll() is not None

        # Replacement Worker process on the same task queue.
        ready_file = tmp_path / "worker-2.ready.json"
        process_2 = fault_harness.spawn_worker_process(
            address=address,
            task_queue=task_queue,
            storage_root=work_root,
            config_path=config_2,
            label="worker-2",
            ready_file=ready_file,
        )
        await fault_harness.wait_until(
            lambda: ready_file.is_file(),
            timeout=60,
            description="worker-2 ready",
        )

        async def waiting_after_restart():
            state = await handle.query(AgentJobWorkflow.get_state)
            if (
                state.status == STATUS_WAITING_EVENT
                and state.approval_id == waiting_state.approval_id
            ):
                return state
            return None

        resumed_state = await fault_harness.wait_until(
            waiting_after_restart,
            timeout=60,
            description="durable wait state preserved after Worker restart",
        )
        assert resumed_state.approval_id == waiting_state.approval_id
        assert resumed_state.draft_uri == waiting_state.draft_uri
        assert resumed_state.deadline_at == waiting_state.deadline_at
        assert len(resumed_state.completed_steps) == 1
        # Worker 2 has replayed the wait state; no Activity has run on it yet
        # (only its own worker_ready record is present).
        worker_2_activity = [
            record
            for record in fault_harness.filter_records(
                fault_harness.read_events(event_log), label="worker-2"
            )
            if record.activity != "worker"
        ]
        assert worker_2_activity == []

        # The normal approval event resumes the job.
        ack = await handle.execute_update(
            AgentJobWorkflow.submit_event,
            ApprovalEvent(
                event_id="approval-1",
                job_id=job.job_id,
                event_type=EVENT_APPROVAL_RESPONSE,
                approval_id=resumed_state.approval_id,
                decision=DECISION_APPROVED,
            ),
        )
        assert ack.accepted is True
        result = await asyncio.wait_for(handle.result(), timeout=60)
        final_state = await handle.query(AgentJobWorkflow.get_state)
        history = await fault_harness.fetch_history_events(handle)
    finally:
        for process in (process_1, process_2):
            if process is not None and process.poll() is None:
                process.kill()
                await asyncio.to_thread(process.wait, 15)


    assert result.status == STATUS_SUCCEEDED
    assert result.report == "Draft report body"
    assert result.steps_completed == 2
    assert result.publication is not None
    assert final_state.status == STATUS_SUCCEEDED
    assert [step.action for step in final_state.completed_steps] == [
        ACTION_REQUEST_APPROVAL,
        ACTION_COMPLETE,
    ]

    records = fault_harness.read_events(event_log)
    # Step 0 ran once on worker-1 and was not repeated after the restart.
    for activity in ("decide_next_action", "save_draft"):
        entries = fault_harness.filter_records(
            records, activity=activity, step_number=0
        )
        assert {(r.attempt, r.event, r.label) for r in entries} == {
            (1, "started", "worker-1"),
            (1, "completed", "worker-1"),
        }
    assert (
        fault_harness.filter_records(records, label="worker-2", step_number=0)
        == []
    )
    # Step 1 ran only on worker-2, after the approval event.
    step_1 = fault_harness.filter_records(records, step_number=1)
    assert {record.label for record in step_1} == {"worker-2"}
    for activity in ("decide_next_action", "save_final_report", "publish_report"):
        assert (
            fault_harness.attempt_numbers(
                records, activity=activity, step_number=1
            )
            == [1]
        )

    summary = fault_harness.summarize_activity_history(history)
    assert [
        entry
        for entry in summary
        if entry.event in ("failed", "timed_out", "canceled")
    ] == []
    scheduled = fault_harness.select_history_events(summary, event="scheduled")
    counts: dict[str, int] = {}
    for entry in scheduled:
        counts[entry.activity_type] = counts.get(entry.activity_type, 0) + 1
    assert counts == {
        "decide_next_action": 2,
        "save_draft": 1,
        "save_final_report": 1,
        "publish_report": 1,
    }
    started = fault_harness.select_history_events(summary, event="started")
    assert [entry.attempt for entry in started] == [1, 1, 1, 1, 1]

    # One logical publication in the isolated storage of the Worker processes.
    rows = fault_harness.publication_rows(
        work_root / "reports" / "publications.db"
    )
    assert len(rows) == 1
    assert rows[0]["idempotency_key"] == f"{job.job_id}:publish:final"

