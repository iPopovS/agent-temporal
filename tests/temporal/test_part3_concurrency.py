"""Part 3 Stage 2: concurrency limits, admission and approval-wait slot release.

Deterministic tests using the ephemeral ``temporal_env`` and simulated
Activities (no LLM, API key or corpus). The scheduler Workflow is the single
source of truth for total/per-user limits, admission and ordering.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import fault_harness
import pytest
from temporalio import activity, workflow
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import is_cancelled_exception
from temporalio.worker import Worker

from openviking_agent.temporal import starter
from openviking_agent.temporal.activities import (
    publish_report,
    save_draft,
    save_final_report,
)
from openviking_agent.temporal.job_creation import (
    IdempotencyConflictError,
    create_job,
)
from openviking_agent.temporal.models import (
    ACTION_COMPLETE,
    ADMISSION_NONE,
    ADMISSION_QUEUED,
    ADMISSION_REJECTED,
    DECISION_APPROVED,
    ERROR_DEADLINE_EXPIRED,
    EVENT_APPROVAL_RESPONSE,
    PERMIT_STATE_GRANTED,
    PERMIT_STATE_QUEUED,
    PERMIT_STATE_REJECTED,
    STATUS_FAILED,
    STATUS_RUNNING,
    STATUS_SUCCEEDED,
    STATUS_TIMED_OUT,
    STATUS_WAITING_EVENT,
    ApprovalEvent,
    DecideInput,
    Decision,
    DecisionResult,
    ForceReleasePermit,
    PermitAck,
    PermitRelease,
    PermitRequest,
    SchedulerConfig,
    ToolInput,
    ToolResult,
)
from openviking_agent.temporal.scheduler import (
    SchedulerConfigMismatchError,
    SchedulerWorkflow,
    ensure_scheduler,
)
from openviking_agent.temporal.worker import worker_concurrency_settings
from openviking_agent.temporal.workflows import AgentJobWorkflow

# Gate per job for the fast gated-complete Activity (None = no gate).
_GATES: dict[str, asyncio.Event] = {}


@activity.defn(name="decide_next_action")
async def gated_complete_decide(input: DecideInput) -> DecisionResult:
    gate = _GATES.get(input.job_id)
    if gate is not None:
        await gate.wait()
    return DecisionResult(
        decision=Decision(action=ACTION_COMPLETE, report="done"),
        ai_message=None,
    )


@activity.defn(name="execute_tool")
async def unused_execute_tool(input: ToolInput) -> ToolResult:
    return ToolResult(tool_name=input.tool_name, content="ok")


@workflow.defn(sandboxed=False)
class AckSinkWorkflow:
    """Test workflow that records permit acks sent by the scheduler."""

    def __init__(self) -> None:
        self._acks: list[PermitAck] = []

    @workflow.run
    async def run(self) -> None:
        await workflow.wait_condition(lambda: False)

    @workflow.signal
    def permit_ack(self, ack: PermitAck) -> None:
        self._acks.append(ack)

    @workflow.query
    def get_acks(self) -> list[PermitAck]:
        return list(self._acks)


def _job(
    *,
    job_id: str,
    tenant_id: str = "tenant-a",
    deadline_seconds: float = 30.0,
    require_approval: bool = False,
):
    return fault_harness.make_job(
        job_id=job_id,
        tenant_id=tenant_id,
        deadline_seconds=deadline_seconds,
        require_approval=require_approval,
    )


async def _view(client, scheduler_id: str):
    handle = client.get_workflow_handle(scheduler_id)
    return await handle.query(SchedulerWorkflow.get_scheduler_state)


async def _sink_acks(client, job_id: str) -> list:
    handle = client.get_workflow_handle(job_id)
    return await handle.query(AckSinkWorkflow.get_acks)


async def _request(
    client,
    scheduler_id: str,
    *,
    job_id: str,
    tenant_id: str,
    step: int,
    priority: int = 0,
) -> None:
    await client.get_workflow_handle(scheduler_id).signal(
        "request_permit",
        PermitRequest(
            permit_id=f"{job_id}:{step}",
            job_id=job_id,
            tenant_id=tenant_id,
            step_number=step,
            priority=priority,
        ),
    )


async def _release(
    client,
    scheduler_id: str,
    *,
    job_id: str,
    tenant_id: str,
    step: int,
    reason: str = "step_completed",
) -> None:
    await client.get_workflow_handle(scheduler_id).signal(
        "release_permit",
        PermitRelease(
            permit_id=f"{job_id}:{step}",
            job_id=job_id,
            tenant_id=tenant_id,
            step_number=step,
            reason=reason,
        ),
    )


async def _wait_state(client, job_id: str, predicate, description: str):
    async def check():
        state = await client.get_workflow_handle(job_id).query(
            AgentJobWorkflow.get_state
        )
        return state if predicate(state) else None

    return await fault_harness.wait_until(
        check, timeout=15, description=description
    )


async def _start_sinks(client, task_queue: str, job_ids: list[str]) -> dict:
    sinks = {}
    for job_id in job_ids:
        sinks[job_id] = await client.start_workflow(
            AckSinkWorkflow.run, id=job_id, task_queue=task_queue
        )
    return sinks


async def _has_ack(client, job_id: str, step: int, state: str):
    acks = await _sink_acks(client, job_id)
    matches = [
        ack
        for ack in acks
        if ack.job_id == job_id and ack.step_number == step and ack.state == state
    ]
    return matches if matches else None


async def _ack_count(client, job_id: str, count: int):
    acks = await _sink_acks(client, job_id)
    return acks if len(acks) >= count else None


async def _view_where(client, scheduler_id: str, predicate):
    view = await _view(client, scheduler_id)
    return view if predicate(view) else None


@pytest.mark.asyncio
async def test_scheduler_enforces_total_and_per_user_limits_and_fifo_order(
    temporal_env,
):
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=2, per_user_limit=1, queue_limit=5, tick_seconds=0.1
    )
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[SchedulerWorkflow, AckSinkWorkflow],
    ):
        scheduler = await ensure_scheduler(client, config, task_queue=task_queue)
        sid = scheduler.id
        await _start_sinks(client, task_queue, ["job-a", "job-b", "job-c"])

        await _request(client, sid, job_id="job-a", tenant_id="tenant-a", step=0)
        await fault_harness.wait_until(
            lambda: _has_ack(client, "job-a", 0, PERMIT_STATE_GRANTED),
            timeout=10,
            description="job-a granted",
        )
        await _request(client, sid, job_id="job-b", tenant_id="tenant-b", step=0)
        await fault_harness.wait_until(
            lambda: _has_ack(client, "job-b", 0, PERMIT_STATE_GRANTED),
            timeout=10,
            description="job-b granted",
        )

        # job-a is at its per-user limit: its next step is queued even though
        # the total limit is also full; job-c queues behind it in FIFO order.
        await _request(client, sid, job_id="job-a", tenant_id="tenant-a", step=1)
        await _request(client, sid, job_id="job-c", tenant_id="tenant-c", step=0)
        view = await fault_harness.wait_until(
            lambda: _view_where(client, sid, lambda v: v.queue_length == 2),
            timeout=10,
            description="two queued requests",
        )
        assert view.active_total == 2
        assert view.active_by_user == {"tenant-a": 1, "tenant-b": 1}
        assert [item.permit_id for item in view.queued] == ["job-a:1", "job-c:0"]
        assert view.counters.grants_total == 2
        assert view.counters.max_active_total == 2
        assert view.counters.max_active_by_user == {"tenant-a": 1, "tenant-b": 1}

        # Release job-a: the oldest eligible queued request (job-a:1, same
        # tenant now at 0) is granted; job-c stays queued.
        await _release(client, sid, job_id="job-a", tenant_id="tenant-a", step=0)
        await fault_harness.wait_until(
            lambda: _has_ack(client, "job-a", 1, PERMIT_STATE_GRANTED),
            timeout=10,
            description="job-a step 1 granted",
        )
        view = await _view(client, sid)
        assert view.active_total == 2
        assert view.queue_length == 1
        assert [item.permit_id for item in view.queued] == ["job-c:0"]

        # Request another step from tenant-a (ineligible); release job-b and
        # verify the ineligible request stays in place while job-c is granted.
        await _request(client, sid, job_id="job-a", tenant_id="tenant-a", step=2)
        await fault_harness.wait_until(
            lambda: _view_where(client, sid, lambda v: v.queue_length == 2),
            timeout=10,
            description="job-a:2 queued",
        )
        await _release(client, sid, job_id="job-b", tenant_id="tenant-b", step=0)
        await fault_harness.wait_until(
            lambda: _has_ack(client, "job-c", 0, PERMIT_STATE_GRANTED),
            timeout=10,
            description="job-c granted after job-b release",
        )
        view = await _view(client, sid)
        assert [item.permit_id for item in view.queued] == ["job-a:2"]
        assert {permit.permit_id for permit in view.active_permits} == {
            "job-a:1",
            "job-c:0",
        }
        assert view.active_total == 2
        # Duplicate request returns the stored ack and never re-grants.
        grants_before = view.counters.grants_total
        await _request(client, sid, job_id="job-b", tenant_id="tenant-b", step=0)
        acks_b = await fault_harness.wait_until(
            lambda: _ack_count(client, "job-b", 2),
            timeout=10,
            description="duplicate job-b ack",
        )
        assert acks_b[-1].state == PERMIT_STATE_GRANTED
        view = await _view(client, sid)
        assert view.counters.grants_total == grants_before
        assert view.counters.duplicate_requests_total == 1
        assert view.active_total == 2

        # Duplicate release is ignored: no double decrement.
        await _release(client, sid, job_id="job-b", tenant_id="tenant-b", step=0)
        view = await fault_harness.wait_until(
            lambda: _view_where(
                client, sid, lambda v: v.counters.duplicate_releases_total >= 1
            ),
            timeout=10,
            description="duplicate release counted",
        )
        assert view.counters.duplicate_releases_total == 1
        assert view.active_total == 2

        # Clean up remaining permits; all active counters return to zero.
        await _release(client, sid, job_id="job-a", tenant_id="tenant-a", step=1)
        await _release(client, sid, job_id="job-c", tenant_id="tenant-c", step=0)
        view = await fault_harness.wait_until(
            lambda: _view_where(
                client,
                sid,
                lambda v: v.active_total == 1 and v.queue_length == 0,
            ),
            timeout=10,
            description="queued job-a:2 granted after two releases",
        )
        assert [permit.permit_id for permit in view.active_permits] == ["job-a:2"]
        await _release(client, sid, job_id="job-a", tenant_id="tenant-a", step=2)
        view = await fault_harness.wait_until(
            lambda: _view_where(client, sid, lambda v: v.active_total == 0),
            timeout=10,
            description="all permits released",
        )
        assert view.queue_length == 0
        assert view.counters.released_total == 5


@pytest.mark.asyncio
async def test_queue_limit_rejects_with_observable_ack_and_counters(
    temporal_env, caplog
):
    import json

    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1,
        per_user_limit=1,
        queue_limit=1,
        tick_seconds=0.1,
        policy="fifo",
    )
    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[SchedulerWorkflow, AckSinkWorkflow],
        ):
            scheduler = await ensure_scheduler(client, config, task_queue=task_queue)
            sid = scheduler.id
            await _start_sinks(client, task_queue, ["job-a", "job-b", "job-c"])
            await _request(
                client, sid, job_id="job-a", tenant_id="tenant-a", step=0
            )
            await fault_harness.wait_until(
                lambda: _has_ack(client, "job-a", 0, PERMIT_STATE_GRANTED),
                timeout=10,
                description="job-a granted",
            )
            await _request(
                client, sid, job_id="job-b", tenant_id="tenant-b", step=0
            )
            await fault_harness.wait_until(
                lambda: _has_ack(client, "job-b", 0, PERMIT_STATE_QUEUED),
                timeout=10,
                description="job-b queued",
            )
            await _request(
                client, sid, job_id="job-c", tenant_id="tenant-c", step=0
            )
            acks_c = await fault_harness.wait_until(
                lambda: _has_ack(client, "job-c", 0, PERMIT_STATE_REJECTED),
                timeout=10,
                description="job-c rejected",
            )
            rejected_ack = acks_c[-1]
            assert rejected_ack.reason == "queue_full"
            assert rejected_ack.queue_position is None
            assert rejected_ack.state == PERMIT_STATE_REJECTED
            view = await _view(client, sid)
            assert view.queue_length == 1
            assert view.counters.rejected_total == 1
            assert view.counters.rejections_by_user == {"tenant-c": 1}
            assert view.counters.rejected_at_step_0 == 1
            assert view.counters.rejected_later == 0

    scheduler_logs = []
    for record in caplog.records:
        if record.name != "temporalio.workflow":
            continue
        try:
            payload = json.loads(record.getMessage())
        except ValueError:
            continue
        if payload.get("component") == "scheduler":
            scheduler_logs.append(payload)
    reject_logs = [p for p in scheduler_logs if p["event"] == "permit_rejected"]
    assert reject_logs
    reject = reject_logs[-1]
    for field in (
        "job_id",
        "tenant_id",
        "step_number",
        "priority",
        "policy",
        "queue_length",
        "active_total",
        "active_by_user",
        "reason",
        "permit_id",
        "admission_state",
        "queue_position",
    ):
        assert field in reject
    assert reject["reason"] == "queue_full"
    assert reject["admission_state"] == "REJECTED"
    assert reject["policy"] == "fifo"
    assert any(p["event"] == "admission_deferred" for p in scheduler_logs)
    assert any(p["event"] == "slot_granted" for p in scheduler_logs)


@pytest.mark.asyncio
async def test_scheduler_config_mismatch_and_lease_never_auto_releases(
    temporal_env,
):
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1,
        per_user_limit=1,
        queue_limit=2,
        tick_seconds=0.05,
        max_step_duration_seconds=0.2,
    )
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[SchedulerWorkflow, AckSinkWorkflow],
    ):
        scheduler = await ensure_scheduler(client, config, task_queue=task_queue)
        sid = scheduler.id
        with pytest.raises(SchedulerConfigMismatchError):
            await ensure_scheduler(
                client,
                SchedulerConfig(total_limit=5, per_user_limit=1, queue_limit=2),
                task_queue=task_queue,
            )
        await _start_sinks(client, task_queue, ["job-a"])
        await _request(client, sid, job_id="job-a", tenant_id="tenant-a", step=0)
        await fault_harness.wait_until(
            lambda: _has_ack(client, "job-a", 0, PERMIT_STATE_GRANTED),
            timeout=10,
            description="job-a granted",
        )
        # Wait past lease_expires_at (and let the scheduler tick advance its
        # workflow time): the scheduler must not auto-release the permit.
        await asyncio.sleep(1.5)
        view = await _view(client, sid)
        assert view.active_total == 1
        assert view.counters.released_total == 0
        assert "job-a:0" in view.stale_permits

        # Force release requires operator attestation and structured evidence.
        await client.get_workflow_handle(sid).signal(
            "force_release_permit",
            ForceReleasePermit(
                permit_id="job-a:0",
                job_id="job-a",
                tenant_id="tenant-a",
                step_number=0,
                operator="tester",
                evidence={},
                attested_stopped=False,
            ),
        )
        view = await fault_harness.wait_until(
            lambda: _view_where(
                client,
                sid,
                lambda v: v.counters.force_release_rejections_total >= 1,
            ),
            timeout=10,
            description="force release rejected",
        )
        assert view.active_total == 1

        await client.get_workflow_handle(sid).signal(
            "force_release_permit",
            ForceReleasePermit(
                permit_id="job-a:0",
                job_id="job-a",
                tenant_id="tenant-a",
                step_number=0,
                operator="tester",
                evidence={"worker": "stopped", "activity_task_closed": True},
                attested_stopped=True,
            ),
        )
        view = await fault_harness.wait_until(
            lambda: _view_where(
                client, sid, lambda v: v.counters.force_releases_total >= 1
            ),
            timeout=10,
            description="force release recorded",
        )
        assert view.active_total == 0
        assert view.job_high_water["job-a"] == 0


def test_worker_concurrency_settings_are_safety_net(monkeypatch):
    monkeypatch.delenv("MAX_CONCURRENT_ACTIVITIES", raising=False)
    monkeypatch.delenv("MAX_CONCURRENT_WORKFLOW_TASKS", raising=False)
    activities, workflow_tasks = worker_concurrency_settings()
    assert activities == 100
    assert workflow_tasks >= 100
    monkeypatch.setenv("MAX_CONCURRENT_ACTIVITIES", "20")
    monkeypatch.setenv("MAX_CONCURRENT_WORKFLOW_TASKS", "55")
    assert worker_concurrency_settings() == (20, 55)


@pytest.mark.asyncio
async def test_approval_wait_releases_and_reacquires_slot(
    temporal_env, storage_env: Path
):
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1, per_user_limit=1, queue_limit=5, tick_seconds=0.1
    )
    job_a = fault_harness.make_job(
        tenant_id="tenant-a", require_approval=True, deadline_seconds=60
    )
    job_b = fault_harness.make_job(tenant_id="tenant-b", deadline_seconds=60)
    scripts = fault_harness.DecisionScripts(
        [
            fault_harness.DecisionScript(
                job_id=job_a.job_id,
                step_number=0,
                action=fault_harness.SCRIPT_REQUEST_APPROVAL,
                report="Draft body",
            ),
            fault_harness.DecisionScript(
                job_id=job_b.job_id,
                step_number=0,
                action=fault_harness.SCRIPT_COMPLETE,
                report="B result",
            ),
        ]
    )
    harness = fault_harness.Harness(scripts=scripts)
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=fault_harness.build_fake_activities(harness),
    ):
        scheduler = await ensure_scheduler(client, config, task_queue=task_queue)
        sid = scheduler.id
        handle_a = await client.start_workflow(
            AgentJobWorkflow.run, job_a, id=job_a.job_id, task_queue=task_queue
        )
        state_a = await _wait_state(
            client,
            job_a.job_id,
            lambda state: state.status == STATUS_WAITING_EVENT
            and len(state.completed_steps) == 1,
            "job A waiting for approval",
        )
        # The approval-waiting job holds no permit and occupies no slot.
        assert state_a.admission_state == ADMISSION_NONE
        assert state_a.permit_id is None
        view = await _view(client, sid)
        assert view.active_total == 0
        assert view.active_by_user == {}
        assert view.queue_length == 0

        # Another job can use the released slot while job A waits.
        handle_b = await client.start_workflow(
            AgentJobWorkflow.run, job_b, id=job_b.job_id, task_queue=task_queue
        )
        result_b = await asyncio.wait_for(handle_b.result(), timeout=30)
        assert result_b.status == STATUS_SUCCEEDED
        still_waiting = await client.get_workflow_handle(job_a.job_id).query(
            AgentJobWorkflow.get_state
        )
        assert still_waiting.status == STATUS_WAITING_EVENT
        view = await _view(client, sid)
        assert view.active_total == 0
        assert view.counters.grants_by_user == {"tenant-a": 1, "tenant-b": 1}

        # Approval resumes job A: it requests a new permit for step 1.
        ack = await handle_a.execute_update(
            AgentJobWorkflow.submit_event,
            ApprovalEvent(
                event_id="approval-1",
                job_id=job_a.job_id,
                event_type=EVENT_APPROVAL_RESPONSE,
                approval_id=state_a.approval_id,
                decision=DECISION_APPROVED,
            ),
        )
        assert ack.accepted is True
        result_a = await asyncio.wait_for(handle_a.result(), timeout=30)
        assert result_a.status == STATUS_SUCCEEDED
        view = await fault_harness.wait_until(
            lambda: _view_where(
                client,
                sid,
                lambda v: v.counters.grants_total == 3
                and v.counters.completed_jobs_total == 2,
            ),
            timeout=10,
            description="job A step 1 grant and completions",
        )
        assert view.active_total == 0
        assert view.queue_length == 0
        assert view.counters.grants_by_user == {"tenant-a": 2, "tenant-b": 1}
        assert view.job_high_water[job_a.job_id] == 1
        assert view.job_high_water[job_b.job_id] == 0


@pytest.mark.asyncio
async def test_admission_rejection_ends_job_with_machine_readable_error(
    temporal_env, storage_env: Path
):
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1, per_user_limit=1, queue_limit=0, tick_seconds=0.1
    )
    blocker = fault_harness.make_job(tenant_id="tenant-a", deadline_seconds=60)
    rejected = fault_harness.make_job(tenant_id="tenant-b", deadline_seconds=60)
    gate = asyncio.Event()
    _GATES[blocker.job_id] = gate
    try:
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=[
                gated_complete_decide,
                unused_execute_tool,
                save_draft,
                save_final_report,
                publish_report,
            ],
        ):
            scheduler = await ensure_scheduler(
                client, config, task_queue=task_queue
            )
            sid = scheduler.id
            blocker_handle = await client.start_workflow(
                AgentJobWorkflow.run,
                blocker,
                id=blocker.job_id,
                task_queue=task_queue,
            )
            await fault_harness.wait_until(
                lambda: _view_where(client, sid, lambda v: v.active_total == 1),
                timeout=15,
                description="blocker holds the single permit",
            )
            rejected_handle = await client.start_workflow(
                AgentJobWorkflow.run,
                rejected,
                id=rejected.job_id,
                task_queue=task_queue,
            )
            result = await asyncio.wait_for(rejected_handle.result(), timeout=15)
            assert result.status == STATUS_FAILED
            assert result.error == "admission_rejected:queue_full"
            assert result.admission_state == ADMISSION_REJECTED
            assert result.steps_completed == 0
            view = await fault_harness.wait_until(
                lambda: _view_where(
                    client, sid, lambda v: v.counters.rejected_total == 1
                ),
                timeout=10,
                description="rejection counted",
            )
            assert view.queue_length == 0
            assert view.active_total == 1
            assert view.counters.rejections_by_user == {"tenant-b": 1}
            assert view.counters.rejected_at_step_0 == 1
            assert view.job_high_water[rejected.job_id] == 0
            gate.set()
            blocker_result = await asyncio.wait_for(
                blocker_handle.result(), timeout=15
            )
            assert blocker_result.status == STATUS_SUCCEEDED
            await fault_harness.wait_until(
                lambda: _view_where(client, sid, lambda v: v.active_total == 0),
                timeout=10,
                description="blocker released after completion",
            )
    finally:
        _GATES.pop(blocker.job_id, None)


@pytest.mark.asyncio
async def test_deferred_job_observable_and_deadline_and_cancel_while_queued(
    temporal_env, storage_env: Path
):
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1, per_user_limit=1, queue_limit=3, tick_seconds=0.1
    )
    blocker = fault_harness.make_job(tenant_id="tenant-a", deadline_seconds=60)
    deferred = fault_harness.make_job(tenant_id="tenant-b", deadline_seconds=60)
    deadline_job = fault_harness.make_job(tenant_id="tenant-c", deadline_seconds=0.5)
    cancel_job = fault_harness.make_job(tenant_id="tenant-d", deadline_seconds=60)
    gate = asyncio.Event()
    _GATES[blocker.job_id] = gate
    try:
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=[
                gated_complete_decide,
                unused_execute_tool,
                save_draft,
                save_final_report,
                publish_report,
            ],
        ):
            scheduler = await ensure_scheduler(
                client, config, task_queue=task_queue
            )
            sid = scheduler.id
            blocker_handle = await client.start_workflow(
                AgentJobWorkflow.run,
                blocker,
                id=blocker.job_id,
                task_queue=task_queue,
            )
            await fault_harness.wait_until(
                lambda: _view_where(client, sid, lambda v: v.active_total == 1),
                timeout=15,
                description="blocker holds the single permit",
            )
            deferred_handle = await client.start_workflow(
                AgentJobWorkflow.run,
                deferred,
                id=deferred.job_id,
                task_queue=task_queue,
            )
            deferred_state = await _wait_state(
                client,
                deferred.job_id,
                lambda state: state.status == STATUS_RUNNING
                and state.admission_state == ADMISSION_QUEUED
                and state.queue_position is not None,
                "deferred job observable as RUNNING + admission_state QUEUED",
            )
            assert deferred_state.permit_id == f"{deferred.job_id}:0"
            assert deferred_state.queue_position is not None
            view = await _view(client, sid)
            assert view.active_total == 1
            assert view.queue_length == 1
            assert [item.permit_id for item in view.queued] == [
                f"{deferred.job_id}:0"
            ]

            # Deadline counts queue time: the queued job times out and its
            # queued request is removed (no silent drop or indefinite block).
            deadline_handle = await client.start_workflow(
                AgentJobWorkflow.run,
                deadline_job,
                id=deadline_job.job_id,
                task_queue=task_queue,
            )
            deadline_result = await asyncio.wait_for(
                deadline_handle.result(), timeout=15
            )
            assert deadline_result.status == STATUS_TIMED_OUT
            assert deadline_result.error == ERROR_DEADLINE_EXPIRED
            view = await fault_harness.wait_until(
                lambda: _view_where(
                    client,
                    sid,
                    lambda v: v.queue_length == 1
                    and all(item.job_id != deadline_job.job_id for item in v.queued),
                ),
                timeout=10,
                description="deadline job removed from queue",
            )
            assert view.active_total == 1
            assert view.job_high_water[deadline_job.job_id] == 0

            # A queued job remains cancellable; cancellation removes it.
            cancel_handle = await client.start_workflow(
                AgentJobWorkflow.run,
                cancel_job,
                id=cancel_job.job_id,
                task_queue=task_queue,
            )
            await _wait_state(
                client,
                cancel_job.job_id,
                lambda state: state.admission_state == ADMISSION_QUEUED,
                "cancel job queued",
            )
            await cancel_handle.cancel(reason="queued cancel")
            with pytest.raises(WorkflowFailureError) as exc_info:
                await asyncio.wait_for(cancel_handle.result(), timeout=15)
            assert is_cancelled_exception(exc_info.value.cause)
            view = await fault_harness.wait_until(
                lambda: _view_where(
                    client,
                    sid,
                    lambda v: v.queue_length == 1
                    and all(item.job_id != cancel_job.job_id for item in v.queued),
                ),
                timeout=10,
                description="cancelled queued job removed",
            )
            assert view.active_total == 1

            gate.set()
            blocker_result = await asyncio.wait_for(
                blocker_handle.result(), timeout=15
            )
            deferred_result = await asyncio.wait_for(
                deferred_handle.result(), timeout=15
            )
            assert blocker_result.status == STATUS_SUCCEEDED
            assert deferred_result.status == STATUS_SUCCEEDED
            view = await fault_harness.wait_until(
                lambda: _view_where(
                    client,
                    sid,
                    lambda v: v.active_total == 0
                    and v.queue_length == 0
                    and v.counters.completed_jobs_total == 4,
                ),
                timeout=10,
                description="all queued work resolved",
            )
            assert view.counters.grants_total == 2
            assert view.counters.released_total == 2
    finally:
        _GATES.pop(blocker.job_id, None)


@pytest.mark.asyncio
async def test_release_permit_on_cancel_and_deadline_while_holding_slot(
    temporal_env, storage_env: Path
):
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1, per_user_limit=1, queue_limit=3, tick_seconds=0.1
    )
    cancel_job = fault_harness.make_job(tenant_id="tenant-a", deadline_seconds=60)
    deadline_job = fault_harness.make_job(tenant_id="tenant-b", deadline_seconds=0.5)
    cancel_gate = asyncio.Event()
    deadline_gate = asyncio.Event()
    _GATES[cancel_job.job_id] = cancel_gate
    _GATES[deadline_job.job_id] = deadline_gate
    try:
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=[
                gated_complete_decide,
                unused_execute_tool,
                save_draft,
                save_final_report,
                publish_report,
            ],
        ):
            scheduler = await ensure_scheduler(
                client, config, task_queue=task_queue
            )
            sid = scheduler.id
            cancel_handle = await client.start_workflow(
                AgentJobWorkflow.run,
                cancel_job,
                id=cancel_job.job_id,
                task_queue=task_queue,
            )
            await fault_harness.wait_until(
                lambda: _view_where(client, sid, lambda v: v.active_total == 1),
                timeout=15,
                description="cancel job holds the permit",
            )
            await cancel_handle.cancel(reason="cancel holding")
            with pytest.raises(WorkflowFailureError) as exc_info:
                await asyncio.wait_for(cancel_handle.result(), timeout=15)
            assert is_cancelled_exception(exc_info.value.cause)
            view = await fault_harness.wait_until(
                lambda: _view_where(client, sid, lambda v: v.active_total == 0),
                timeout=10,
                description="permit released on cancellation",
            )
            assert view.queue_length == 0
            cancel_gate.set()

            deadline_handle = await client.start_workflow(
                AgentJobWorkflow.run,
                deadline_job,
                id=deadline_job.job_id,
                task_queue=task_queue,
            )
            await fault_harness.wait_until(
                lambda: _view_where(client, sid, lambda v: v.active_total == 1),
                timeout=15,
                description="deadline job holds the permit",
            )
            result = await asyncio.wait_for(deadline_handle.result(), timeout=15)
            assert result.status == STATUS_TIMED_OUT
            assert result.error == ERROR_DEADLINE_EXPIRED
            view = await fault_harness.wait_until(
                lambda: _view_where(client, sid, lambda v: v.active_total == 0),
                timeout=10,
                description="permit released on deadline expiry",
            )
            assert view.queue_length == 0
            deadline_gate.set()
    finally:
        _GATES.pop(cancel_job.job_id, None)
        _GATES.pop(deadline_job.job_id, None)


@pytest.mark.asyncio
async def test_scheduler_continue_as_new_preserves_full_state(temporal_env):
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=2,
        per_user_limit=1,
        queue_limit=5,
        tick_seconds=0.05,
        continue_as_new_history_length=100,
    )
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[SchedulerWorkflow, AckSinkWorkflow],
    ):
        scheduler = await ensure_scheduler(client, config, task_queue=task_queue)
        sid = scheduler.id
        await _start_sinks(client, task_queue, ["job-a", "job-b", "job-c"])
        await _request(client, sid, job_id="job-a", tenant_id="tenant-a", step=0)
        await _request(client, sid, job_id="job-b", tenant_id="tenant-b", step=0)
        await fault_harness.wait_until(
            lambda: _has_ack(client, "job-a", 0, PERMIT_STATE_GRANTED),
            timeout=10,
            description="job-a granted",
        )
        await fault_harness.wait_until(
            lambda: _has_ack(client, "job-b", 0, PERMIT_STATE_GRANTED),
            timeout=10,
            description="job-b granted",
        )
        await _request(client, sid, job_id="job-a", tenant_id="tenant-a", step=1)
        await _request(client, sid, job_id="job-c", tenant_id="tenant-c", step=0)
        before = await fault_harness.wait_until(
            lambda: _view_where(client, sid, lambda v: v.queue_length == 2),
            timeout=10,
            description="queued state before continue-as-new",
        )
        assert before.counters.grants_total == 2
        assert before.counters.queued_total == 4
        assert before.next_enqueue_sequence == 4
        assert before.policy_state.rr_ring == ["tenant-a", "tenant-c"]

        fresh = client.get_workflow_handle(sid)
        initial_run_id = (await fresh.describe()).run_id

        async def continued():
            description = await fresh.describe()
            if description.run_id != initial_run_id:
                return description
            return None

        description = await fault_harness.wait_until(
            continued, timeout=30, description="scheduler Continue-As-New"
        )
        # Continue-As-New keeps the Workflow ID (only the run ID changes), so
        # external handles and the get_scheduler_state query keep working.
        assert description.id == sid
        assert description.run_id != initial_run_id
        view = await fault_harness.wait_until(
            lambda: _view_where(
                client,
                sid,
                lambda v: v.queue_length == 2 and v.active_total == 2,
            ),
            timeout=15,
            description="state rebuilt after Continue-As-New",
        )
        assert view.config == config
        assert {permit.permit_id for permit in view.active_permits} == {
            "job-a:0",
            "job-b:0",
        }
        assert [item.permit_id for item in view.queued] == ["job-a:1", "job-c:0"]
        assert view.counters.grants_total == 2
        assert view.counters.queued_total == 4
        assert view.next_enqueue_sequence == 4
        assert view.policy_state.rr_ring == ["tenant-a", "tenant-c"]
        assert view.job_high_water == {
            "job-a": 1,
            "job-b": 0,
            "job-c": 0,
        }
        assert view.job_to_permit["job-a"] == "job-a:0"
        assert view.job_to_permit["job-b"] == "job-b:0"

        # Duplicate request still deduplicated after the Continue-As-New and
        # returns the stored ack for the current permit.
        assert await _ack_count(client, "job-b", 1)
        await _request(client, sid, job_id="job-b", tenant_id="tenant-b", step=0)
        acks_b = await fault_harness.wait_until(
            lambda: _ack_count(client, "job-b", 2),
            timeout=10,
            description="duplicate ack after continue-as-new",
        )
        assert acks_b[-1].state == PERMIT_STATE_GRANTED
        view = await _view(client, sid)
        assert view.counters.duplicate_requests_total == 1
        assert view.counters.grants_total == 2

        # Ordering and dispatch still work after the Continue-As-New.
        await _release(client, sid, job_id="job-a", tenant_id="tenant-a", step=0)
        await fault_harness.wait_until(
            lambda: _has_ack(client, "job-a", 1, PERMIT_STATE_GRANTED),
            timeout=10,
            description="queued job-a:1 granted after release",
        )
        view = await _view(client, sid)
        assert {permit.permit_id for permit in view.active_permits} == {
            "job-a:1",
            "job-b:0",
        }
        assert [item.permit_id for item in view.queued] == ["job-c:0"]
        assert view.job_high_water["job-a"] == 1


@pytest.mark.asyncio
async def test_end_to_end_total_and_per_user_limits_bound_running_steps(
    temporal_env, storage_env: Path
):
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=2, per_user_limit=1, queue_limit=6, tick_seconds=0.1
    )
    jobs = [
        fault_harness.make_job(tenant_id="tenant-a", deadline_seconds=60),
        fault_harness.make_job(tenant_id="tenant-a", deadline_seconds=60),
        fault_harness.make_job(tenant_id="tenant-b", deadline_seconds=60),
    ]
    tenant_by_job = {job.job_id: job.tenant_id for job in jobs}
    scripts = []
    for job in jobs:
        scripts.extend(
            [
                fault_harness.DecisionScript(
                    job_id=job.job_id,
                    step_number=0,
                    action=fault_harness.SCRIPT_TOOL,
                    tool_name="keyword_search",
                    arguments={"query": "q0"},
                ),
                fault_harness.DecisionScript(
                    job_id=job.job_id,
                    step_number=1,
                    action=fault_harness.SCRIPT_TOOL,
                    tool_name="keyword_search",
                    arguments={"query": "q1"},
                ),
                fault_harness.DecisionScript(
                    job_id=job.job_id,
                    step_number=2,
                    action=fault_harness.SCRIPT_COMPLETE,
                    report="final",
                ),
            ]
        )
    harness = fault_harness.Harness(
        scripts=fault_harness.DecisionScripts(scripts),
        plan=fault_harness.FaultPlan(
            (
                fault_harness.FaultRule(
                    activity="decide_next_action",
                    action=fault_harness.FAULT_SLEEP,
                    delay_seconds=0.2,
                ),
                fault_harness.FaultRule(
                    activity="execute_tool",
                    action=fault_harness.FAULT_SLEEP,
                    delay_seconds=0.2,
                ),
            )
        ),
    )
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=fault_harness.build_fake_activities(harness),
        max_concurrent_activities=4,
    ):
        scheduler = await ensure_scheduler(client, config, task_queue=task_queue)
        sid = scheduler.id
        handles = [
            await client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            for job in jobs
        ]
        results = await asyncio.wait_for(
            asyncio.gather(*(handle.result() for handle in handles)), timeout=60
        )
        assert all(result.status == STATUS_SUCCEEDED for result in results)
        view = await fault_harness.wait_until(
            lambda: _view_where(
                client,
                sid,
                lambda v: v.active_total == 0
                and v.queue_length == 0
                and v.counters.completed_jobs_total == 3,
            ),
            timeout=15,
            description="all jobs completed and permits released",
        )

    # Compute actual overlapping Activity executions from recorded timestamps.
    events = list(harness.recorder.events)
    ends: dict[tuple[str, str], float] = {}
    starts: list[tuple[float, str, str]] = []
    for record in events:
        if record.activity_id is None or record.job_id is None:
            continue
        key = (record.job_id, record.activity_id)
        if record.event == "started":
            starts.append((record.timestamp, record.job_id, record.activity_id))
        elif record.event in ("completed", "failed"):
            ends[key] = record.timestamp
    max_total = 0
    max_by_tenant: dict[str, int] = {}
    for timestamp, _, _ in starts:
        active = [
            job_id
            for start, job_id, activity_id in starts
            if start <= timestamp
            < ends.get((job_id, activity_id), float("inf"))
        ]
        max_total = max(max_total, len(active))
        per_tenant: dict[str, int] = {}
        for job_id in active:
            tenant = tenant_by_job[job_id]
            per_tenant[tenant] = per_tenant.get(tenant, 0) + 1
        for tenant, count in per_tenant.items():
            max_by_tenant[tenant] = max(max_by_tenant.get(tenant, 0), count)
    assert max_total <= 2
    assert max_total >= 1
    assert max_by_tenant.get("tenant-a", 0) <= 1
    assert max_by_tenant.get("tenant-b", 0) <= 1
    assert view.counters.max_active_total <= 2
    assert all(count <= 1 for count in view.counters.max_active_by_user.values())
    assert view.counters.grants_total == 9
    assert view.counters.max_active_total == 2


@pytest.mark.asyncio
async def test_submission_is_atomic_when_retried_with_same_tenant_and_key(
    temporal_env, storage_env: Path
):
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=2, per_user_limit=1, queue_limit=5, tick_seconds=0.1
    )
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=[
            gated_complete_decide,
            unused_execute_tool,
            save_draft,
            save_final_report,
            publish_report,
        ],
    ):
        await ensure_scheduler(client, config, task_queue=task_queue)
        key = f"submission-{uuid.uuid4().hex[:8]}"
        now = datetime.now(UTC)
        job = starter.build_job_input(
            question="Who is the individual?",
            tenant="tenant-sub",
            idempotency_key=key,
            now=now,
        )
        first = await create_job(client, job, task_queue=task_queue)
        assert first.duplicate is False
        retry = await create_job(
            client,
            starter.build_job_input(
                question="Who is the individual?",
                tenant="tenant-sub",
                idempotency_key=key,
                now=now + timedelta(minutes=5),
            ),
            task_queue=task_queue,
        )
        assert retry.duplicate is True
        assert retry.job.job_id == job.job_id
        assert retry.job.created_at == job.created_at
        assert retry.job.deadline_at == job.deadline_at

        with pytest.raises(IdempotencyConflictError):
            await create_job(
                client,
                starter.build_job_input(
                    question="A different question?",
                    tenant="tenant-sub",
                    idempotency_key=key,
                    now=now + timedelta(minutes=6),
                ),
                task_queue=task_queue,
            )

        result = await asyncio.wait_for(first.handle.result(), timeout=30)
        assert result.status == STATUS_SUCCEEDED
        closed_retry = await create_job(
            client,
            starter.build_job_input(
                question="Who is the individual?",
                tenant="tenant-sub",
                idempotency_key=key,
                now=now + timedelta(hours=1),
            ),
            task_queue=task_queue,
        )
        assert closed_retry.duplicate is True
        assert closed_retry.job.job_id == job.job_id
        history = await first.handle.fetch_history()
        started = sum(
            1
            for event in history.events
            if event.HasField("workflow_execution_started_event_attributes")
        )
        assert started == 1
