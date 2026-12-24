"""Part 3 Stage 4: repeatable automated Part 3 tests.

Deterministic tests using the ephemeral ``temporal_env``, the fake Activities
from ``fault_harness`` and the Part 3 ``Part3Harness`` (scheduler query
sampling, scheduler slot-event recording and executing-Activity overlap). No
LLM, API key or OpenViking corpus is required; storage is isolated under
pytest ``tmp_path`` by the ``storage_env`` fixture.

Coverage map (docs/part3-design.md and docs/part3/04-tests.md):

1. total concurrency limit (scheduler permits and executing Activities);
2. per-user concurrency limit when the total limit is not reached;
3. admission/queue limit deferral and rejection outcomes;
4. fair scheduling and no starvation across users;
5. FIFO comparison with the same resources and job stream;
6. approval-wait slot release and re-acquire;
7. step-boundary scheduling and the short-job waiting limitation;
8. starvation protection / equal treatment (priority is not interpreted);
9. scheduler metrics/query and permit-vs-Activity distinction;
10. permit idempotency after Worker restart and scheduler replay;
11. submission atomicity after a simulated crash before/after start;
12. scheduler Continue-As-New state and Workflow ID preservation;
13. permit lease safety for a terminated Workflow;
14. Part 1/2 regression (run the existing suites).

Temporal native Fairness is not implemented in Part 3, so the tests use the
scheduler's ``fair``/``fifo`` policies and do not enable
``matching.enableFairness=true``.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import fault_harness
import pytest
from temporalio import activity, workflow
from temporalio.worker import Replayer, Worker

from openviking_agent.temporal import starter
from openviking_agent.temporal.activities import (
    publish_report,
    save_draft,
    save_final_report,
)
from openviking_agent.temporal.job_creation import create_job
from openviking_agent.temporal.models import (
    ACTION_COMPLETE,
    ADMISSION_GRANTED,
    ADMISSION_NONE,
    ADMISSION_QUEUED,
    ADMISSION_REJECTED,
    DECISION_APPROVED,
    EVENT_APPROVAL_RESPONSE,
    PERMIT_STATE_GRANTED,
    POLICY_FAIR,
    POLICY_FIFO,
    STATUS_FAILED,
    STATUS_RUNNING,
    STATUS_SUCCEEDED,
    STATUS_WAITING_EVENT,
    ApprovalEvent,
    DecideInput,
    Decision,
    DecisionResult,
    ForceReleasePermit,
    JobFinished,
    PermitAck,
    PermitRelease,
    PermitRequest,
    SchedulerConfig,
    ToolInput,
    ToolResult,
    scheduler_workflow_id,
)
from openviking_agent.temporal.scheduler import (
    SchedulerWorkflow,
    ensure_scheduler,
)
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


async def _view(client, scheduler_id: str):
    return await client.get_workflow_handle(scheduler_id).query(
        SchedulerWorkflow.get_scheduler_state
    )


async def _view_where(client, scheduler_id: str, predicate):
    view = await _view(client, scheduler_id)
    return view if predicate(view) else None


async def _sink_acks(client, job_id: str) -> list[PermitAck]:
    return await client.get_workflow_handle(job_id).query(
        AckSinkWorkflow.get_acks
    )


async def _ack_where(client, job_id: str, step: int, state: str):
    acks = await _sink_acks(client, job_id)
    matches = [
        ack
        for ack in acks
        if ack.job_id == job_id
        and ack.step_number == step
        and ack.state == state
    ]
    return matches[-1] if matches else None


async def _ack_count(client, job_id: str, count: int):
    acks = await _sink_acks(client, job_id)
    return acks if len(acks) >= count else None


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


async def _start_sinks(client, task_queue: str, job_ids: list[str]) -> None:
    for job_id in job_ids:
        await client.start_workflow(
            AckSinkWorkflow.run, id=job_id, task_queue=task_queue
        )


async def _stop_sinks(client, job_ids: list[str]) -> None:
    """Terminate the test sink workflows so a later run can reuse the ids."""
    for job_id in job_ids:
        with contextlib.suppress(Exception):
            await client.get_workflow_handle(job_id).terminate("test cleanup")


async def _wait_state(client, job_id: str, predicate, description: str):
    async def check():
        state = await client.get_workflow_handle(job_id).query(
            AgentJobWorkflow.get_state
        )
        return state if predicate(state) else None

    return await fault_harness.wait_until(
        check, timeout=15, description=description
    )



async def _run_stream_with_harness(
    client,
    task_queue: str,
    *,
    policy: str,
    requests: list[tuple[str, str, int]],
    total_limit: int = 1,
    per_user_limit: int = 1,
    queue_limit: int = 32,
    priorities: dict[tuple[str, int], int] | None = None,
):
    """Run one scheduler request stream and return ``(part3, final_view)``.

    All requests are enqueued first; the initial grants fill ``total_limit``.
    Each release frees one slot and the scheduler grants the next queued
    request under ``policy``. The grant order and waiting times are read from
    the harness's recorded scheduler slot events.
    """
    config = SchedulerConfig(
        total_limit=total_limit,
        per_user_limit=per_user_limit,
        queue_limit=queue_limit,
        tick_seconds=0.05,
        policy=policy,
    )
    part3 = fault_harness.Part3Harness(config=config, sample_interval=0.02)
    job_ids = sorted({job_id for job_id, _, _ in requests})
    priorities = priorities or {}
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[SchedulerWorkflow, AckSinkWorkflow],
    ), part3:
        sid = await part3.start(client, task_queue, config)
        await _start_sinks(client, task_queue, job_ids)
        for job_id, tenant_id, step in requests:
            await _request(
                client,
                sid,
                job_id=job_id,
                tenant_id=tenant_id,
                step=step,
                priority=priorities.get((job_id, step), 0),
            )
        expected = min(total_limit, len(requests))
        await fault_harness.wait_until(
            lambda: len(part3.slot_events_of("slot_granted")) >= expected,
            timeout=15,
            description=f"{policy}: initial grants",
        )
        for _ in range(len(requests) - expected):
            view = await part3.view()
            permit = view.active_permits[0]
            await _release(
                client,
                sid,
                job_id=permit.job_id,
                tenant_id=permit.tenant_id,
                step=permit.step_number,
            )
            expected += 1
            await fault_harness.wait_until(
                lambda expected=expected: len(
                    part3.slot_events_of("slot_granted")
                )
                >= expected,
                timeout=15,
                description=f"{policy}: grant {expected}",
            )
        view = await part3.view()
        for permit in view.active_permits:
            await _release(
                client,
                sid,
                job_id=permit.job_id,
                tenant_id=permit.tenant_id,
                step=permit.step_number,
            )
        final = await fault_harness.wait_until(
            lambda: part3.view_where(
                lambda v: v.active_total == 0 and v.queue_length == 0
            ),
            timeout=15,
            description=f"{policy}: all permits released",
        )
        await _stop_sinks(client, job_ids)
        return part3, final


class _CrashBeforeStartClient:
    """Client proxy that fails the first ``start_workflow`` call."""

    def __init__(self, client) -> None:
        self._client = client
        self._failed = False

    def __getattr__(self, name):
        return getattr(self._client, name)

    async def start_workflow(self, *args, **kwargs):
        if not self._failed:
            self._failed = True
            raise RuntimeError("simulated crash before start_workflow")
        return await self._client.start_workflow(*args, **kwargs)


class _CrashDescribeHandle:
    """Handle proxy whose first ``describe`` raises (simulated crash)."""

    def __init__(self, handle) -> None:
        self._handle = handle

    def __getattr__(self, name):
        return getattr(self._handle, name)

    async def describe(self):
        raise RuntimeError("simulated crash after start_workflow")


class _CrashAfterStartClient:
    """Client proxy that starts the Workflow but fails the first describe."""

    def __init__(self, client) -> None:
        self._client = client
        self._failed = False

    def __getattr__(self, name):
        return getattr(self._client, name)

    async def start_workflow(self, *args, **kwargs):
        handle = await self._client.start_workflow(*args, **kwargs)
        if not self._failed:
            self._failed = True
            return _CrashDescribeHandle(handle)
        return handle



@pytest.mark.asyncio
async def test_total_concurrency_limit_bounds_permits_and_executing_activities(
    temporal_env, storage_env: Path
):
    """More jobs than ``total_limit``: permits and Activities never exceed it."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    total_limit = 2
    per_user_limit = 2
    config = SchedulerConfig(
        total_limit=total_limit,
        per_user_limit=per_user_limit,
        queue_limit=10,
        tick_seconds=0.05,
        policy=POLICY_FAIR,
    )
    jobs = [
        fault_harness.make_job(
            job_id=f"job-{tenant}-{index}",
            tenant_id=tenant,
            deadline_seconds=60,
        )
        for tenant in ("tenant-a", "tenant-b", "tenant-c")
        for index in range(2)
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
    settings = fault_harness.part3_worker_concurrency(total_limit)
    assert settings.max_concurrent_activities >= total_limit
    assert settings.max_concurrent_workflow_tasks >= max(100, total_limit * 4)
    part3 = fault_harness.Part3Harness(
        harness=harness, config=config, sample_interval=0.02
    )
    async with part3, fault_harness.part3_worker(
        client, task_queue, harness, total_limit=total_limit
    ):
        await part3.start(client, task_queue, config)
        handles = [
            await client.start_workflow(
                AgentJobWorkflow.run,
                job,
                id=job.job_id,
                task_queue=task_queue,
            )
            for job in jobs
        ]
        results = await asyncio.wait_for(
            asyncio.gather(*(handle.result() for handle in handles)),
            timeout=60,
        )
        assert all(result.status == STATUS_SUCCEEDED for result in results)
        view = await fault_harness.wait_until(
            lambda: part3.view_where(
                lambda v: v.active_total == 0
                and v.queue_length == 0
                and v.counters.completed_jobs_total == len(jobs)
            ),
            timeout=15,
            description="all jobs completed and permits released",
        )
    # Scheduler active permits (granted/active steps).
    assert part3.max_active_steps() <= total_limit
    assert part3.max_active_steps() >= 1
    assert view.counters.max_active_total == total_limit
    assert all(
        count <= per_user_limit
        for count in view.counters.max_active_by_user.values()
    )
    # Actually executing Activities, measured separately from the permits.
    assert part3.max_executing_activities() <= total_limit
    assert part3.max_executing_activities() >= 1
    assert part3.max_executing_activities() <= view.counters.max_active_total
    executing_by_tenant = part3.max_executing_activities_by_tenant(tenant_by_job)
    assert all(
        count <= per_user_limit for count in executing_by_tenant.values()
    )
    assert view.counters.grants_total == len(jobs) * 2
    assert view.counters.released_total == len(jobs) * 2
    assert view.counters.completed_jobs_total == len(jobs)
    assert view.counters.max_queue_length >= 1



@pytest.mark.asyncio
async def test_per_user_limit_bounds_single_user_below_total_limit(
    temporal_env, storage_env: Path
):
    """A single user never exceeds ``per_user_limit`` even below ``total_limit``."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    total_limit = 4
    per_user_limit = 1
    config = SchedulerConfig(
        total_limit=total_limit,
        per_user_limit=per_user_limit,
        queue_limit=10,
        tick_seconds=0.05,
        policy=POLICY_FAIR,
    )
    jobs = [
        fault_harness.make_job(
            job_id=f"job-a-{index}",
            tenant_id="tenant-a",
            deadline_seconds=60,
        )
        for index in range(3)
    ]
    tenant_by_job = {job.job_id: "tenant-a" for job in jobs}
    scripts = [
        fault_harness.DecisionScript(
            job_id=job.job_id,
            step_number=0,
            action=fault_harness.SCRIPT_COMPLETE,
            report="done",
        )
        for job in jobs
    ]
    harness = fault_harness.Harness(
        scripts=fault_harness.DecisionScripts(scripts),
        plan=fault_harness.FaultPlan(
            (
                fault_harness.FaultRule(
                    activity="decide_next_action",
                    action=fault_harness.FAULT_SLEEP,
                    delay_seconds=0.3,
                ),
            )
        ),
    )
    part3 = fault_harness.Part3Harness(
        harness=harness, config=config, sample_interval=0.02
    )
    async with part3, fault_harness.part3_worker(
        client, task_queue, harness, total_limit=total_limit
    ):
        await part3.start(client, task_queue, config)
        handles = [
            await client.start_workflow(
                AgentJobWorkflow.run,
                job,
                id=job.job_id,
                task_queue=task_queue,
            )
            for job in jobs
        ]
        results = await asyncio.wait_for(
            asyncio.gather(*(handle.result() for handle in handles)),
            timeout=60,
        )
        assert all(result.status == STATUS_SUCCEEDED for result in results)
        view = await fault_harness.wait_until(
            lambda: part3.view_where(
                lambda v: v.active_total == 0
                and v.queue_length == 0
                and v.counters.completed_jobs_total == len(jobs)
            ),
            timeout=15,
            description="all single-user jobs completed",
        )
    assert part3.max_active_steps() <= per_user_limit
    assert part3.max_active_steps() < total_limit
    assert part3.max_executing_activities() <= per_user_limit
    executing_by_tenant = part3.max_executing_activities_by_tenant(tenant_by_job)
    assert executing_by_tenant.get("tenant-a", 0) <= per_user_limit
    assert view.counters.max_active_total == per_user_limit
    assert view.counters.max_active_by_user == {"tenant-a": per_user_limit}
    assert view.counters.grants_by_user == {"tenant-a": len(jobs)}
    assert view.counters.completed_jobs_total == len(jobs)
    assert view.counters.max_queue_length >= 1



@pytest.mark.asyncio
async def test_admission_deferral_and_rejection_are_observable(
    temporal_env, storage_env: Path
):
    """Queue overflow is rejected; a deferred job is observable and not dropped."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1, per_user_limit=1, queue_limit=1, tick_seconds=0.05
    )
    blocker = fault_harness.make_job(
        job_id="job-blocker", tenant_id="tenant-a", deadline_seconds=60
    )
    deferred = fault_harness.make_job(
        job_id="job-deferred", tenant_id="tenant-b", deadline_seconds=60
    )
    rejected = fault_harness.make_job(
        job_id="job-rejected", tenant_id="tenant-c", deadline_seconds=60
    )
    gate = asyncio.Event()
    _GATES[blocker.job_id] = gate
    try:
        harness = fault_harness.Harness(
            scripts=fault_harness.DecisionScripts(
                [
                    fault_harness.DecisionScript(
                        job_id=blocker.job_id,
                        step_number=0,
                        action=fault_harness.SCRIPT_COMPLETE,
                        report="blocker",
                    ),
                    fault_harness.DecisionScript(
                        job_id=deferred.job_id,
                        step_number=0,
                        action=fault_harness.SCRIPT_COMPLETE,
                        report="deferred",
                    ),
                    fault_harness.DecisionScript(
                        job_id=rejected.job_id,
                        step_number=0,
                        action=fault_harness.SCRIPT_COMPLETE,
                        report="rejected",
                    ),
                ]
            )
        )
        part3 = fault_harness.Part3Harness(
            harness=harness, config=config, sample_interval=0.02
        )
        async with part3, fault_harness.part3_worker(
            client,
            task_queue,
            harness,
            total_limit=1,
            activities=[
                gated_complete_decide,
                unused_execute_tool,
                save_draft,
                save_final_report,
                publish_report,
            ],
        ):
            await part3.start(client, task_queue, config)
            blocker_handle = await client.start_workflow(
                AgentJobWorkflow.run,
                blocker,
                id=blocker.job_id,
                task_queue=task_queue,
            )
            await fault_harness.wait_until(
                lambda: part3.view_where(lambda v: v.active_total == 1),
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
            rejected_handle = await client.start_workflow(
                AgentJobWorkflow.run,
                rejected,
                id=rejected.job_id,
                task_queue=task_queue,
            )
            rejected_result = await asyncio.wait_for(
                rejected_handle.result(), timeout=15
            )
            assert rejected_result.status == STATUS_FAILED
            assert rejected_result.error == "admission_rejected:queue_full"
            assert rejected_result.admission_state == ADMISSION_REJECTED
            assert rejected_result.steps_completed == 0

            view = await fault_harness.wait_until(
                lambda: part3.view_where(
                    lambda v: v.counters.rejected_total == 1
                ),
                timeout=10,
                description="rejection counted",
            )
            assert view.queue_length == 1
            assert view.active_total == 1
            assert view.counters.rejections_by_user == {"tenant-c": 1}
            assert view.counters.rejected_at_step_0 == 1
            assert view.counters.rejected_later == 0
            # Harness recorded the admission outcomes with timestamps.
            outcomes = part3.admission_outcomes()
            assert outcomes.get("admission_deferred", 0) >= 1
            assert outcomes.get("permit_rejected", 0) == 1
            rejected_events = part3.slot_events_of("permit_rejected")
            assert rejected_events[-1].reason == "queue_full"
            assert rejected_events[-1].admission_state == "REJECTED"
            assert rejected_events[-1].queue_position is None
            deferred_events = part3.slot_events_of("admission_deferred")
            assert deferred_events[-1].admission_state == "QUEUED"
            assert deferred_events[-1].queue_position == 1
            # No silent drop: the deferred job completes after the release.
            gate.set()
            blocker_result = await asyncio.wait_for(
                blocker_handle.result(), timeout=15
            )
            deferred_result = await asyncio.wait_for(
                deferred_handle.result(), timeout=15
            )
            assert blocker_result.status == STATUS_SUCCEEDED
            assert deferred_result.status == STATUS_SUCCEEDED
            final = await fault_harness.wait_until(
                lambda: part3.view_where(
                    lambda v: v.active_total == 0
                    and v.queue_length == 0
                    and v.counters.completed_jobs_total == 3
                ),
                timeout=15,
                description="all admission outcomes resolved",
            )
            assert final.counters.grants_total == 2
            assert final.counters.released_total == 2
    finally:
        _GATES.pop(blocker.job_id, None)



@pytest.mark.asyncio
async def test_step_boundary_scheduling_does_not_interrupt_running_step(
    temporal_env, storage_env: Path
):
    """A running step is not interrupted; the slot is released at the boundary."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1, per_user_limit=1, queue_limit=5, tick_seconds=0.05
    )
    long_job = fault_harness.make_job(
        job_id="job-long", tenant_id="tenant-a", deadline_seconds=60
    )
    short_job = fault_harness.make_job(
        job_id="job-short", tenant_id="tenant-b", deadline_seconds=60
    )
    scripts = fault_harness.DecisionScripts(
        [
            fault_harness.DecisionScript(
                job_id=long_job.job_id,
                step_number=0,
                action=fault_harness.SCRIPT_TOOL,
                tool_name="keyword_search",
                arguments={"query": "long"},
            ),
            fault_harness.DecisionScript(
                job_id=long_job.job_id,
                step_number=1,
                action=fault_harness.SCRIPT_COMPLETE,
                report="long done",
            ),
            fault_harness.DecisionScript(
                job_id=short_job.job_id,
                step_number=0,
                action=fault_harness.SCRIPT_COMPLETE,
                report="short done",
            ),
        ]
    )
    harness = fault_harness.Harness(
        scripts=scripts,
        plan=fault_harness.FaultPlan(
            (
                fault_harness.FaultRule(
                    activity="decide_next_action",
                    step_number=0,
                    action=fault_harness.FAULT_SLEEP,
                    delay_seconds=0.4,
                ),
                fault_harness.FaultRule(
                    activity="execute_tool",
                    step_number=0,
                    action=fault_harness.FAULT_SLEEP,
                    delay_seconds=0.4,
                ),
            )
        ),
    )
    part3 = fault_harness.Part3Harness(
        harness=harness, config=config, sample_interval=0.02
    )
    async with part3, fault_harness.part3_worker(
        client, task_queue, harness, total_limit=1
    ):
        await part3.start(client, task_queue, config)
        long_handle = await client.start_workflow(
            AgentJobWorkflow.run,
            long_job,
            id=long_job.job_id,
            task_queue=task_queue,
        )
        await fault_harness.wait_until(
            lambda: fault_harness.filter_records(
                harness.recorder.events,
                event="started",
                activity="decide_next_action",
                job_id=long_job.job_id,
                step_number=0,
            ),
            timeout=15,
            description="long job step 0 started",
        )
        short_handle = await client.start_workflow(
            AgentJobWorkflow.run,
            short_job,
            id=short_job.job_id,
            task_queue=task_queue,
        )
        short_state = await _wait_state(
            client,
            short_job.job_id,
            lambda state: state.status == STATUS_RUNNING
            and state.admission_state == ADMISSION_QUEUED,
            "short job queued behind the long step",
        )
        assert short_state.permit_id == f"{short_job.job_id}:0"
        long_result = await asyncio.wait_for(
            long_handle.result(), timeout=30
        )
        short_result = await asyncio.wait_for(
            short_handle.result(), timeout=30
        )
        assert long_result.status == STATUS_SUCCEEDED
        assert short_result.status == STATUS_SUCCEEDED
        await fault_harness.wait_until(
            lambda: part3.view_where(
                lambda v: v.active_total == 0
                and v.queue_length == 0
                and v.counters.completed_jobs_total == 2
            ),
            timeout=15,
            description="both jobs completed",
        )
    # The long step completed normally: no forced interruption/cancellation.
    tool_completed = fault_harness.filter_records(
        harness.recorder.events,
        event="completed",
        activity="execute_tool",
        job_id=long_job.job_id,
        step_number=0,
    )
    assert tool_completed
    assert not fault_harness.filter_records(
        harness.recorder.events, event="cancelled", job_id=long_job.job_id
    )
    # The slot was released at the step boundary, after the tool Activity.
    long_release = [
        event
        for event in part3.slot_events_of("slot_released")
        if event.job_id == long_job.job_id and event.step_number == 0
    ]
    assert long_release
    assert long_release[0].reason == "step_completed"
    assert long_release[0].timestamp >= tool_completed[0].timestamp
    # The short job was granted only after the long step's slot was released.
    short_grant = [
        event
        for event in part3.slot_events_of("slot_granted")
        if event.job_id == short_job.job_id and event.step_number == 0
    ]
    assert short_grant
    assert short_grant[0].timestamp >= long_release[0].timestamp
    # Documented limitation: the short job waited for the long step to finish.
    assert short_grant[0].wait_seconds is not None
    assert short_grant[0].wait_seconds >= 0.3
    short_started = fault_harness.filter_records(
        harness.recorder.events,
        event="started",
        activity="decide_next_action",
        job_id=short_job.job_id,
        step_number=0,
    )
    assert short_started
    assert short_started[0].timestamp >= tool_completed[0].timestamp



@pytest.mark.asyncio
async def test_scheduler_query_exposes_metrics_and_permit_vs_activity_distinction(
    temporal_env, storage_env: Path
):
    """The scheduler query exposes the documented metrics and counters."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1, per_user_limit=1, queue_limit=1, tick_seconds=0.05
    )
    blocker = fault_harness.make_job(
        job_id="job-blocker", tenant_id="tenant-a", deadline_seconds=60
    )
    queued = fault_harness.make_job(
        job_id="job-queued", tenant_id="tenant-b", deadline_seconds=60
    )
    rejected = fault_harness.make_job(
        job_id="job-rejected", tenant_id="tenant-c", deadline_seconds=60
    )
    gate = asyncio.Event()
    _GATES[blocker.job_id] = gate
    try:
        harness = fault_harness.Harness(
            scripts=fault_harness.DecisionScripts(
                [
                    fault_harness.DecisionScript(
                        job_id=blocker.job_id,
                        step_number=0,
                        action=fault_harness.SCRIPT_COMPLETE,
                        report="blocker",
                    ),
                    fault_harness.DecisionScript(
                        job_id=queued.job_id,
                        step_number=0,
                        action=fault_harness.SCRIPT_COMPLETE,
                        report="queued",
                    ),
                    fault_harness.DecisionScript(
                        job_id=rejected.job_id,
                        step_number=0,
                        action=fault_harness.SCRIPT_COMPLETE,
                        report="rejected",
                    ),
                ]
            ),
            plan=fault_harness.FaultPlan(
                (
                    fault_harness.FaultRule(
                        activity="decide_next_action",
                        action=fault_harness.FAULT_SLEEP,
                        delay_seconds=0.05,
                    ),
                )
            ),
        )
        harness.gates[blocker.job_id] = gate
        part3 = fault_harness.Part3Harness(
            harness=harness, config=config, sample_interval=0.02
        )
        async with part3, fault_harness.part3_worker(
            client,
            task_queue,
            harness,
            total_limit=1,
        ):
            await part3.start(client, task_queue, config)
            blocker_handle = await client.start_workflow(
                AgentJobWorkflow.run,
                blocker,
                id=blocker.job_id,
                task_queue=task_queue,
            )
            await fault_harness.wait_until(
                lambda: part3.view_where(lambda v: v.active_total == 1),
                timeout=15,
                description="blocker holds the permit",
            )
            queued_handle = await client.start_workflow(
                AgentJobWorkflow.run,
                queued,
                id=queued.job_id,
                task_queue=task_queue,
            )
            await _wait_state(
                client,
                queued.job_id,
                lambda state: state.admission_state == ADMISSION_QUEUED,
                "queued job observable",
            )
            rejected_handle = await client.start_workflow(
                AgentJobWorkflow.run,
                rejected,
                id=rejected.job_id,
                task_queue=task_queue,
            )
            rejected_result = await asyncio.wait_for(
                rejected_handle.result(), timeout=15
            )
            assert rejected_result.status == STATUS_FAILED
            # Sample while the queued job is waiting: oldest queued age.
            await asyncio.sleep(0.2)
            sample = await part3.sample_now()
            assert sample.queue_length == 1
            assert sample.active_total == 1
            assert sample.active_by_user == {"tenant-a": 1}
            assert sample.oldest_queued_age_seconds is not None
            assert sample.oldest_queued_age_seconds >= 0.0
            view = await part3.view()
            assert view.active_steps == view.active_total == 1
            assert view.queue_length == 1
            assert view.active_by_user == {"tenant-a": 1}
            assert view.counters.rejected_total == 1
            assert view.counters.rejections_by_user == {"tenant-c": 1}
            assert view.counters.rejected_at_step_0 == 1
            assert view.counters.max_queue_length == 1
            assert view.counters.max_active_total == 1
            assert view.counters.max_active_by_user == {"tenant-a": 1}
            assert view.counters.max_observed_queue_age_seconds >= 0.0
            assert view.counters.max_wait_seconds >= 0.0

            gate.set()
            blocker_result = await asyncio.wait_for(
                blocker_handle.result(), timeout=15
            )
            queued_result = await asyncio.wait_for(
                queued_handle.result(), timeout=15
            )
            assert blocker_result.status == STATUS_SUCCEEDED
            assert queued_result.status == STATUS_SUCCEEDED
            final = await fault_harness.wait_until(
                lambda: part3.view_where(
                    lambda v: v.active_total == 0
                    and v.queue_length == 0
                    and v.counters.completed_jobs_total == 3
                ),
                timeout=15,
                description="all metrics jobs resolved",
            )
            assert final.counters.completed_jobs_total == 3
            assert final.counters.grants_total == 2
            assert final.counters.released_total == 2
            assert final.counters.rejected_total == 1
            assert (
                final.counters.wait_seconds_by_user.get("tenant-b", 0.0)
                > 0.0
            )
            assert final.counters.max_wait_seconds > 0.0
            assert (
                final.counters.max_wait_seconds_by_user.get("tenant-b", 0.0)
                > 0.0
            )
            assert (
                final.counters.permit_held_seconds_by_user.get(
                    "tenant-a", 0.0
                )
                > 0.0
            )
            assert (
                final.counters.permit_held_seconds_by_user.get(
                    "tenant-b", 0.0
                )
                > 0.0
            )
            assert final.counters.max_permit_held_seconds > 0.0
            # Granted/active permits vs actually executing Activities.
            assert part3.max_active_steps() <= 1
            assert part3.max_executing_activities() <= 1
            assert (
                part3.max_executing_activities()
                <= final.counters.max_active_total
            )
            activity_seconds = part3.activity_execution_seconds_by_tenant(
                {
                    "job-blocker": "tenant-a",
                    "job-queued": "tenant-b",
                    "job-rejected": "tenant-c",
                }
            )
            assert activity_seconds.get("tenant-a", 0.0) > 0.0
            assert activity_seconds.get("tenant-b", 0.0) > 0.0
            assert (
                final.counters.permit_held_seconds_by_user["tenant-a"]
                + 0.1
                >= activity_seconds["tenant-a"]
            )
            assert (
                final.counters.permit_held_seconds_by_user["tenant-b"]
                + 0.1
                >= activity_seconds["tenant-b"]
            )
    finally:
        _GATES.pop(blocker.job_id, None)



@pytest.mark.asyncio
async def test_scheduler_replay_and_duplicate_after_worker_restart(temporal_env):
    """Scheduler history replays; duplicate request/release after restart is safe."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1, per_user_limit=1, queue_limit=5, tick_seconds=0.05
    )
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[SchedulerWorkflow, AckSinkWorkflow],
    ):
        scheduler = await ensure_scheduler(client, config, task_queue=task_queue)
        sid = scheduler.id
        await _start_sinks(client, task_queue, ["job-a"])
        await _request(client, sid, job_id="job-a", tenant_id="tenant-a", step=0)
        await fault_harness.wait_until(
            lambda: _ack_where(client, "job-a", 0, PERMIT_STATE_GRANTED),
            timeout=10,
            description="job-a granted",
        )
        view = await _view(client, sid)
        assert view.active_total == 1
        assert view.counters.grants_total == 1
        history = await client.get_workflow_handle(sid).fetch_history()
    # Replay the scheduler history against the unchanged Workflow.
    replayer = Replayer(workflows=[SchedulerWorkflow])
    replay_result = await replayer.replay_workflow(history)
    assert replay_result.replay_failure is None
    # Restart the Worker on the same task queue: the scheduler resumes.
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[SchedulerWorkflow, AckSinkWorkflow],
    ):
        # Duplicate request after the restart: no double grant.
        await _request(client, sid, job_id="job-a", tenant_id="tenant-a", step=0)
        acks = await fault_harness.wait_until(
            lambda: _ack_count(client, "job-a", 2),
            timeout=10,
            description="duplicate ack after restart",
        )
        assert acks[-1].state == PERMIT_STATE_GRANTED
        view = await _view(client, sid)
        assert view.counters.grants_total == 1
        assert view.counters.duplicate_requests_total == 1
        assert view.active_total == 1
        # Release once, then duplicate release after the restart: no double release.
        await _release(client, sid, job_id="job-a", tenant_id="tenant-a", step=0)
        view = await fault_harness.wait_until(
            lambda: _view_where(client, sid, lambda v: v.active_total == 0),
            timeout=10,
            description="permit released",
        )
        assert view.counters.released_total == 1
        await _release(client, sid, job_id="job-a", tenant_id="tenant-a", step=0)
        view = await fault_harness.wait_until(
            lambda: _view_where(
                client,
                sid,
                lambda v: v.counters.duplicate_releases_total >= 1,
            ),
            timeout=10,
            description="duplicate release ignored",
        )
        assert view.counters.duplicate_releases_total == 1
        assert view.counters.released_total == 1
        assert view.active_total == 0



@pytest.mark.asyncio
async def test_terminated_workflow_permit_is_held_and_force_release_requires_attestation(
    temporal_env, storage_env: Path
):
    """A terminated Workflow's permit is held; force release needs attestation."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1,
        per_user_limit=1,
        queue_limit=2,
        tick_seconds=0.05,
        max_step_duration_seconds=0.2,
    )
    job = fault_harness.make_job(
        job_id="job-terminated", tenant_id="tenant-a", deadline_seconds=60
    )
    gate = asyncio.Event()
    _GATES[job.job_id] = gate
    try:
        harness = fault_harness.Harness(
            scripts=fault_harness.DecisionScripts(
                [
                    fault_harness.DecisionScript(
                        job_id=job.job_id,
                        step_number=0,
                        action=fault_harness.SCRIPT_COMPLETE,
                        report="done",
                    ),
                ]
            )
        )
        part3 = fault_harness.Part3Harness(
            harness=harness, config=config, sample_interval=0.02
        )
        async with part3, fault_harness.part3_worker(
            client,
            task_queue,
            harness,
            total_limit=1,
            activities=[
                gated_complete_decide,
                unused_execute_tool,
                save_draft,
                save_final_report,
                publish_report,
            ],
        ):
            try:
                sid = await part3.start(client, task_queue, config)
                handle = await client.start_workflow(
                    AgentJobWorkflow.run,
                    job,
                    id=job.job_id,
                    task_queue=task_queue,
                )
                await fault_harness.wait_until(
                    lambda: part3.view_where(lambda v: v.active_total == 1),
                    timeout=15,
                    description="job holds the permit",
                )
                await handle.terminate("test termination")
                # Wait past lease_expires_at: no auto-release.
                await asyncio.sleep(1.0)
                view = await part3.view()
                assert view.active_total == 1
                assert view.counters.released_total == 0
                assert f"{job.job_id}:0" in view.stale_permits

                # Force release without attestation/evidence is rejected.
                await client.get_workflow_handle(sid).signal(
                    "force_release_permit",
                    ForceReleasePermit(
                        permit_id=f"{job.job_id}:0",
                        job_id=job.job_id,
                        tenant_id=job.tenant_id,
                        step_number=0,
                        operator="tester",
                        evidence={},
                        attested_stopped=False,
                    ),
                )
                view = await fault_harness.wait_until(
                    lambda: part3.view_where(
                        lambda v: v.counters.force_release_rejections_total
                        >= 1
                    ),
                    timeout=10,
                    description="force release rejected",
                )
                assert view.active_total == 1
                # Force release with attestation and evidence is recorded.
                await client.get_workflow_handle(sid).signal(
                    "force_release_permit",
                    ForceReleasePermit(
                        permit_id=f"{job.job_id}:0",
                        job_id=job.job_id,
                        tenant_id=job.tenant_id,
                        step_number=0,
                        operator="tester",
                        evidence={
                            "worker": "stopped",
                            "activity_task_closed": True,
                        },
                        attested_stopped=True,
                    ),
                )
                view = await fault_harness.wait_until(
                    lambda: part3.view_where(
                        lambda v: v.counters.force_releases_total >= 1
                    ),
                    timeout=10,
                    description="force release recorded",
                )
                assert view.active_total == 0
                assert view.job_high_water[job.job_id] == 0
            finally:
                gate.set()
    finally:
        _GATES.pop(job.job_id, None)



@pytest.mark.asyncio
async def test_submission_atomicity_after_simulated_crash_before_and_after_start(
    temporal_env, storage_env: Path
):
    """Retrying create_job after a crash returns the same job, started once."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=2, per_user_limit=1, queue_limit=5, tick_seconds=0.05
    )
    now = datetime.now(UTC)
    key_before = f"crash-before-{uuid.uuid4().hex[:8]}"
    job_before = starter.build_job_input(
        question="Who is the individual?",
        tenant="tenant-crash",
        idempotency_key=key_before,
        now=now,
    )
    key_after = f"crash-after-{uuid.uuid4().hex[:8]}"
    job_after = starter.build_job_input(
        question="Who is the individual?",
        tenant="tenant-crash",
        idempotency_key=key_after,
        now=now,
    )
    harness = fault_harness.Harness(
        scripts=fault_harness.DecisionScripts(
            [
                fault_harness.DecisionScript(
                    job_id=job_before.job_id,
                    step_number=0,
                    action=fault_harness.SCRIPT_COMPLETE,
                    report="before",
                ),
                fault_harness.DecisionScript(
                    job_id=job_after.job_id,
                    step_number=0,
                    action=fault_harness.SCRIPT_COMPLETE,
                    report="after",
                ),
            ]
        )
    )
    part3 = fault_harness.Part3Harness(
        harness=harness, config=config, sample_interval=0.02
    )
    async with part3, fault_harness.part3_worker(
        client, task_queue, harness, total_limit=2
    ):
        await part3.start(client, task_queue, config)
        # Crash before start_workflow: the first attempt starts nothing.
        with pytest.raises(
            RuntimeError, match="simulated crash before start_workflow"
        ):
            await create_job(
                _CrashBeforeStartClient(client),
                job_before,
                task_queue=task_queue,
            )
        retry_before = await create_job(
            client,
            starter.build_job_input(
                question="Who is the individual?",
                tenant="tenant-crash",
                idempotency_key=key_before,
                now=now + timedelta(minutes=1),
            ),
            task_queue=task_queue,
        )
        assert retry_before.duplicate is False
        assert retry_before.job.job_id == job_before.job_id
        result_before = await asyncio.wait_for(
            retry_before.handle.result(), timeout=30
        )
        assert result_before.status == STATUS_SUCCEEDED
        history_before = await retry_before.handle.fetch_history()
        started_before = sum(
            1
            for event in history_before.events
            if event.HasField("workflow_execution_started_event_attributes")
        )
        assert started_before == 1
        # Crash after start_workflow: the Workflow started, caller crashed.
        with pytest.raises(
            RuntimeError, match="simulated crash after start_workflow"
        ):
            await create_job(
                _CrashAfterStartClient(client),
                job_after,
                task_queue=task_queue,
            )
        retry_after = await create_job(
            client,
            starter.build_job_input(
                question="Who is the individual?",
                tenant="tenant-crash",
                idempotency_key=key_after,
                now=now + timedelta(minutes=1),
            ),
            task_queue=task_queue,
        )
        assert retry_after.duplicate is True
        assert retry_after.job.job_id == job_after.job_id
        result_after = await asyncio.wait_for(
            retry_after.handle.result(), timeout=30
        )
        assert result_after.status == STATUS_SUCCEEDED
        history_after = await retry_after.handle.fetch_history()
        started_after = sum(
            1
            for event in history_after.events
            if event.HasField("workflow_execution_started_event_attributes")
        )
        assert started_after == 1
        # The scheduler only handles permit requests from the started job.
        view = await fault_harness.wait_until(
            lambda: part3.view_where(
                lambda v: v.counters.completed_jobs_total == 2
            ),
            timeout=15,
            description="both crash-retry jobs completed",
        )
        assert view.counters.grants_total == 2
        assert view.job_high_water[job_before.job_id] == 0
        assert view.job_high_water[job_after.job_id] == 0



@pytest.mark.asyncio
async def test_admission_state_transitions_observable_via_query_and_cli_status(
    temporal_env, storage_env: Path, monkeypatch, capsys
):
    """admission_state transitions are visible via get_state and CLI status."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1, per_user_limit=1, queue_limit=5, tick_seconds=0.05
    )
    holder = fault_harness.make_job(
        job_id="job-holder", tenant_id="tenant-a", deadline_seconds=60
    )
    queued = fault_harness.make_job(
        job_id="job-queued", tenant_id="tenant-b", deadline_seconds=60
    )
    gate = asyncio.Event()
    _GATES[holder.job_id] = gate
    try:
        harness = fault_harness.Harness(
            scripts=fault_harness.DecisionScripts(
                [
                    fault_harness.DecisionScript(
                        job_id=holder.job_id,
                        step_number=0,
                        action=fault_harness.SCRIPT_COMPLETE,
                        report="holder",
                    ),
                    fault_harness.DecisionScript(
                        job_id=queued.job_id,
                        step_number=0,
                        action=fault_harness.SCRIPT_COMPLETE,
                        report="queued",
                    ),
                ]
            )
        )
        part3 = fault_harness.Part3Harness(
            harness=harness, config=config, sample_interval=0.02
        )
        async with part3, fault_harness.part3_worker(
            client,
            task_queue,
            harness,
            total_limit=1,
            activities=[
                gated_complete_decide,
                unused_execute_tool,
                save_draft,
                save_final_report,
                publish_report,
            ],
        ):
            await part3.start(client, task_queue, config)
            holder_handle = await client.start_workflow(
                AgentJobWorkflow.run,
                holder,
                id=holder.job_id,
                task_queue=task_queue,
            )
            holder_state = await _wait_state(
                client,
                holder.job_id,
                lambda state: state.admission_state == ADMISSION_GRANTED,
                "holder granted",
            )
            assert holder_state.status == STATUS_RUNNING
            assert holder_state.permit_id == f"{holder.job_id}:0"
            assert holder_state.queue_position is None
            queued_handle = await client.start_workflow(
                AgentJobWorkflow.run,
                queued,
                id=queued.job_id,
                task_queue=task_queue,
            )
            queued_state = await _wait_state(
                client,
                queued.job_id,
                lambda state: state.admission_state == ADMISSION_QUEUED
                and state.queue_position is not None,
                "queued observable",
            )
            assert queued_state.status == STATUS_RUNNING
            assert queued_state.permit_id == f"{queued.job_id}:0"
            assert queued_state.queue_position == 1
            # CLI status prints the same admission fields.
            monkeypatch.setenv(
                "TEMPORAL_ADDRESS", fault_harness.env_address(temporal_env)
            )
            code = await starter.main(["status", queued.job_id])
            assert code == 0
            output = capsys.readouterr().out
            assert "admission_state: QUEUED" in output
            assert f"permit_id: {queued.job_id}:0" in output
            assert "queue_position: 1" in output

            gate.set()
            holder_result = await asyncio.wait_for(
                holder_handle.result(), timeout=30
            )
            queued_result = await asyncio.wait_for(
                queued_handle.result(), timeout=30
            )
            assert holder_result.status == STATUS_SUCCEEDED
            assert queued_result.status == STATUS_SUCCEEDED
            final_holder = await client.get_workflow_handle(
                holder.job_id
            ).query(AgentJobWorkflow.get_state)
            assert final_holder.admission_state == ADMISSION_NONE
            assert final_holder.permit_id is None
            final_queued = await client.get_workflow_handle(
                queued.job_id
            ).query(AgentJobWorkflow.get_state)
            assert final_queued.admission_state == ADMISSION_NONE
            assert final_queued.permit_id is None
    finally:
        _GATES.pop(holder.job_id, None)



@pytest.mark.asyncio
async def test_activity_failure_releases_permit(temporal_env, storage_env: Path):
    """A permanent Activity failure releases the permit with activity_failed."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1, per_user_limit=1, queue_limit=5, tick_seconds=0.05
    )
    job = fault_harness.make_job(
        job_id="job-fail", tenant_id="tenant-a", deadline_seconds=60
    )
    harness = fault_harness.Harness(
        scripts=fault_harness.DecisionScripts(
            [
                fault_harness.DecisionScript(
                    job_id=job.job_id,
                    step_number=0,
                    action=fault_harness.SCRIPT_COMPLETE,
                    report="done",
                ),
            ]
        ),
        plan=fault_harness.FaultPlan(
            (
                fault_harness.FaultRule(
                    activity="decide_next_action",
                    action=fault_harness.FAULT_ERROR,
                    error_type="InvalidInput",
                    message="permanent failure",
                    retryable=False,
                ),
            )
        ),
    )
    part3 = fault_harness.Part3Harness(
        harness=harness, config=config, sample_interval=0.02
    )
    async with part3, fault_harness.part3_worker(
        client, task_queue, harness, total_limit=1
    ):
        await part3.start(client, task_queue, config)
        handle = await client.start_workflow(
            AgentJobWorkflow.run,
            job,
            id=job.job_id,
            task_queue=task_queue,
        )
        result = await asyncio.wait_for(handle.result(), timeout=30)
        assert result.status == STATUS_FAILED
        assert "activity_failed:decide_next_action:InvalidInput" in (
            result.error or ""
        )
        view = await fault_harness.wait_until(
            lambda: part3.view_where(
                lambda v: v.active_total == 0
                and v.counters.completed_jobs_total == 1
            ),
            timeout=15,
            description="permit released after Activity failure",
        )
        assert view.counters.released_total == 1
        assert view.counters.grants_total == 1
    releases = [
        event
        for event in part3.slot_events_of("slot_released")
        if event.job_id == job.job_id
    ]
    assert releases
    assert releases[-1].reason == "activity_failed"



@pytest.mark.asyncio
async def test_single_scheduler_invariant_and_closed_scheduler_error(temporal_env):
    """One scheduler per task queue; a closed scheduler is an explicit error."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1, per_user_limit=1, queue_limit=2, tick_seconds=0.05
    )
    async with Worker(
        client, task_queue=task_queue, workflows=[SchedulerWorkflow]
    ):
        first = await ensure_scheduler(client, config, task_queue=task_queue)
        second = await ensure_scheduler(client, config, task_queue=task_queue)
        assert first.id == second.id
        history = await first.fetch_history()
        started = sum(
            1
            for event in history.events
            if event.HasField("workflow_execution_started_event_attributes")
        )
        assert started == 1
        # A different task queue gets a different deterministic scheduler ID.
        other_queue = fault_harness.unique_task_queue()
        assert scheduler_workflow_id(task_queue) != scheduler_workflow_id(
            other_queue
        )
        # A closed scheduler is an explicit error, not a silent second scheduler.
        await first.terminate("test close")
        with pytest.raises(RuntimeError, match="is closed"):
            await ensure_scheduler(client, config, task_queue=task_queue)



@pytest.mark.asyncio
async def test_late_request_after_job_finished_is_ignored_and_high_water_retained(
    temporal_env,
):
    """A late request after JobFinished is ignored; the high-water mark stays."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1, per_user_limit=1, queue_limit=5, tick_seconds=0.05
    )
    part3 = fault_harness.Part3Harness(config=config, sample_interval=0.02)
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[SchedulerWorkflow, AckSinkWorkflow],
    ), part3:
        sid = await part3.start(client, task_queue, config)
        await _start_sinks(client, task_queue, ["job-a"])
        await _request(
            client, sid, job_id="job-a", tenant_id="tenant-a", step=0
        )
        await fault_harness.wait_until(
            lambda: _ack_where(client, "job-a", 0, PERMIT_STATE_GRANTED),
            timeout=10,
            description="job-a granted",
        )
        await _release(
            client, sid, job_id="job-a", tenant_id="tenant-a", step=0
        )
        await fault_harness.wait_until(
            lambda: _view_where(client, sid, lambda v: v.active_total == 0),
            timeout=10,
            description="job-a released",
        )
        await client.get_workflow_handle(sid).signal(
            "job_finished",
            JobFinished(
                job_id="job-a",
                tenant_id="tenant-a",
                status=STATUS_SUCCEEDED,
                steps_completed=1,
            ),
        )
        view = await fault_harness.wait_until(
            lambda: _view_where(
                client,
                sid,
                lambda v: v.counters.completed_jobs_total == 1,
            ),
            timeout=10,
            description="job-a finished",
        )
        assert view.job_high_water["job-a"] == 0
        grants_before = view.counters.grants_total
        # A late request for a higher step is ignored after JobFinished.
        await _request(
            client, sid, job_id="job-a", tenant_id="tenant-a", step=1
        )
        view = await fault_harness.wait_until(
            lambda: _view_where(
                client,
                sid,
                lambda v: any(
                    event.event == "late_request_ignored_after_finish"
                    for event in part3.slot_events
                ),
            ),
            timeout=10,
            description="late request ignored",
        )
        assert view.counters.grants_total == grants_before
        assert view.active_total == 0
        assert view.queue_length == 0
        assert view.job_high_water["job-a"] == 0
        late_events = part3.slot_events_of(
            "late_request_ignored_after_finish"
        )
        assert late_events[-1].job_id == "job-a"
        assert late_events[-1].reason == "job_finished"



@pytest.mark.asyncio
async def test_harness_records_fair_vs_fifo_grant_order_and_waiting_times(
    temporal_env,
):
    """Same stream and limits: fair round-robin vs FIFO oldest-eligible."""
    client = temporal_env.client
    requests = [
        (f"job-a{index}", "tenant-a", 0) for index in range(1, 11)
    ] + [
        ("job-b1", "tenant-b", 0),
        ("job-b2", "tenant-b", 0),
        ("job-c1", "tenant-c", 0),
        ("job-c2", "tenant-c", 0),
    ]
    fair_part3, fair_final = await _run_stream_with_harness(
        client,
        fault_harness.unique_task_queue(),
        policy=POLICY_FAIR,
        requests=requests,
    )
    fifo_part3, fifo_final = await _run_stream_with_harness(
        client,
        fault_harness.unique_task_queue(),
        policy=POLICY_FIFO,
        requests=requests,
    )
    assert fair_part3.grant_order() == [
        ("job-a1", 0),
        ("job-a2", 0),
        ("job-b1", 0),
        ("job-c1", 0),
        ("job-a3", 0),
        ("job-b2", 0),
        ("job-c2", 0),
        ("job-a4", 0),
        ("job-a5", 0),
        ("job-a6", 0),
        ("job-a7", 0),
        ("job-a8", 0),
        ("job-a9", 0),
        ("job-a10", 0),
    ]
    assert fifo_part3.grant_order() == [
        (f"job-a{index}", 0) for index in range(1, 11)
    ] + [
        ("job-b1", 0),
        ("job-b2", 0),
        ("job-c1", 0),
        ("job-c2", 0),
    ]
    # Fairness property: each light tenant is granted before the heavy
    # tenant's third grant; FIFO serves all ten heavy requests first.
    fair_order = fair_part3.grant_order()
    heavy_third = fair_order.index(("job-a3", 0))
    for light in (("job-b1", 0), ("job-c1", 0)):
        index = fair_order.index(light)
        assert index < heavy_third
        heavy_before = sum(
            1 for job_id, _ in fair_order[:index] if job_id.startswith("job-a")
        )
        assert heavy_before <= 2
    fifo_order = fifo_part3.grant_order()
    assert fifo_order.index(("job-b1", 0)) == 10
    assert fifo_order.index(("job-c1", 0)) == 12
    # Same resources/limits; only the policy differs.
    for final in (fair_final, fifo_final):
        assert final.config.total_limit == 1
        assert final.config.per_user_limit == 1
        assert final.config.queue_limit == 32
        assert final.counters.grants_total == len(requests)
        assert final.counters.grants_by_user == {
            "tenant-a": 10,
            "tenant-b": 2,
            "tenant-c": 2,
        }
        assert final.counters.max_active_total == 1
        assert all(
            count <= 1 for count in final.counters.max_active_by_user.values()
        )
        assert final.counters.max_wait_seconds >= 0.0
        assert final.counters.max_wait_seconds_by_user
    assert fair_final.config.policy == POLICY_FAIR
    assert fifo_final.config.policy == POLICY_FIFO
    # Harness recorded slot timestamps, waiting times and active-step bounds.
    for part3 in (fair_part3, fifo_part3):
        grants = part3.slot_events_of("slot_granted")
        assert len(grants) == len(requests)
        assert all(event.timestamp > 0.0 for event in grants)
        assert all(event.wait_seconds is not None for event in grants)
        assert part3.max_active_steps() <= 1
        assert all(
            count <= 1 for count in part3.max_active_steps_by_user().values()
        )
        assert part3.grants_by_user() == {
            "tenant-a": 10,
            "tenant-b": 2,
            "tenant-c": 2,
        }



@pytest.mark.asyncio
async def test_approval_wait_slot_release_and_reacquire_recorded_by_harness(
    temporal_env, storage_env: Path
):
    """WAITING_EVENT holds no permit; another job uses the slot; re-acquire."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1, per_user_limit=1, queue_limit=5, tick_seconds=0.05
    )
    job_a = fault_harness.make_job(
        job_id="job-approval-a",
        tenant_id="tenant-a",
        require_approval=True,
        deadline_seconds=60,
    )
    job_b = fault_harness.make_job(
        job_id="job-approval-b", tenant_id="tenant-b", deadline_seconds=60
    )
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
    part3 = fault_harness.Part3Harness(
        harness=harness, config=config, sample_interval=0.02
    )
    async with part3, fault_harness.part3_worker(
        client, task_queue, harness, total_limit=1
    ):
        await part3.start(client, task_queue, config)
        handle_a = await client.start_workflow(
            AgentJobWorkflow.run,
            job_a,
            id=job_a.job_id,
            task_queue=task_queue,
        )
        state_a = await _wait_state(
            client,
            job_a.job_id,
            lambda state: state.status == STATUS_WAITING_EVENT
            and len(state.completed_steps) == 1,
            "job A waiting for approval",
        )
        assert state_a.admission_state == ADMISSION_NONE
        assert state_a.permit_id is None
        view = await part3.view()
        assert view.active_total == 0
        assert view.active_by_user == {}
        assert view.queue_length == 0
        # The approval-wait release is recorded with reason approval_wait.
        releases_a = [
            event
            for event in part3.slot_events_of("slot_released")
            if event.job_id == job_a.job_id and event.step_number == 0
        ]
        assert releases_a
        assert releases_a[-1].reason == "approval_wait"
        # Another job can use the released slot while job A waits.
        handle_b = await client.start_workflow(
            AgentJobWorkflow.run,
            job_b,
            id=job_b.job_id,
            task_queue=task_queue,
        )
        result_b = await asyncio.wait_for(handle_b.result(), timeout=30)
        assert result_b.status == STATUS_SUCCEEDED
        still_waiting = await client.get_workflow_handle(
            job_a.job_id
        ).query(AgentJobWorkflow.get_state)
        assert still_waiting.status == STATUS_WAITING_EVENT
        view = await part3.view()
        assert view.active_total == 0
        assert view.counters.grants_by_user == {
            "tenant-a": 1,
            "tenant-b": 1,
        }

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
        final = await fault_harness.wait_until(
            lambda: part3.view_where(
                lambda v: v.counters.grants_total == 3
                and v.counters.completed_jobs_total == 2
            ),
            timeout=15,
            description="job A step 1 grant and completions",
        )
        assert final.active_total == 0
        assert final.queue_length == 0
        assert final.counters.grants_by_user == {
            "tenant-a": 2,
            "tenant-b": 1,
        }
        assert final.job_high_water[job_a.job_id] == 1
        assert final.job_high_water[job_b.job_id] == 0
    # The waiting job re-acquired a new permit for step 1 after approval.
    grants_a = [
        event
        for event in part3.slot_events_of("slot_granted")
        if event.job_id == job_a.job_id
    ]
    assert [event.step_number for event in grants_a] == [0, 1]
    assert part3.max_active_steps() <= 1
    assert part3.max_executing_activities() <= 1



@pytest.mark.asyncio
async def test_low_priority_job_is_not_starved_equal_treatment(temporal_env):
    """Priority is carried but not interpreted: a low-priority job is not starved."""
    client = temporal_env.client
    requests = [
        (f"job-a{index}", "tenant-a", 0) for index in range(1, 6)
    ] + [("job-b1", "tenant-b", 0)]
    priorities = {
        **{(f"job-a{index}", 0): 1000 for index in range(1, 6)},
        ("job-b1", 0): -100,
    }
    part3, final = await _run_stream_with_harness(
        client,
        fault_harness.unique_task_queue(),
        policy=POLICY_FAIR,
        requests=requests,
        priorities=priorities,
    )
    order = part3.grant_order()
    # Equal-treatment round-robin: the low-priority light tenant is granted
    # before the heavy high-priority tenant's third grant.
    assert order == [
        ("job-a1", 0),
        ("job-a2", 0),
        ("job-b1", 0),
        ("job-a3", 0),
        ("job-a4", 0),
        ("job-a5", 0),
    ]
    assert order.index(("job-b1", 0)) < order.index(("job-a3", 0))
    grants = part3.slot_events_of("slot_granted")
    assert [event.priority for event in grants] == [
        1000,
        1000,
        -100,
        1000,
        1000,
        1000,
    ]
    assert all(event.policy == POLICY_FAIR for event in grants)
    assert final.counters.grants_by_user == {"tenant-a": 5, "tenant-b": 1}
    assert final.counters.max_active_total == 1
    assert final.counters.max_wait_seconds >= 0.0



def test_part3_worker_safety_net_settings():
    """The test/experiment Worker safety net is >= total_limit."""
    for total_limit in (1, 2, 8):
        settings = fault_harness.part3_worker_concurrency(total_limit)
        assert settings.max_concurrent_activities >= total_limit
        assert settings.max_concurrent_workflow_tasks >= max(
            100, total_limit * 4
        )
    explicit = fault_harness.part3_worker_concurrency(
        8, max_concurrent_activities=20, max_concurrent_workflow_tasks=55
    )
    assert explicit.max_concurrent_activities == 20
    assert explicit.max_concurrent_workflow_tasks == 100
    # A requested value below total_limit is raised to the safety net.
    raised = fault_harness.part3_worker_concurrency(
        8, max_concurrent_activities=2
    )
    assert raised.max_concurrent_activities == 8

