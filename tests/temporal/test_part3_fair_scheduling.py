"""Part 3 Stage 3: fair scheduling, FIFO comparison and starvation protection.

Deterministic tests using the ephemeral ``temporal_env`` and a test-only
scheduler sink Workflow (no LLM, API key or corpus). The scheduler Workflow is
the single source of truth for the total/per-user limits, admission and
ordering; the policy is selected by ``SchedulerConfig.policy`` (``fair``
default, ``fifo`` comparison) without changing the job Workflow contract.

The grant order is read from the scheduler's ``slot_granted`` structured logs,
which are emitted synchronously in grant order. The approval-wait slot release
is policy-independent (the job releases before ``wait_condition`` and the
scheduler's release path is the same for both policies) and is covered by
``test_part3_concurrency.py::test_approval_wait_releases_and_reacquires_slot``.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import uuid
from dataclasses import dataclass
from pathlib import Path

import fault_harness
import pytest
from temporalio import activity, workflow
from temporalio.worker import Worker

from openviking_agent.temporal import starter
from openviking_agent.temporal.activities import publish_report, save_final_report
from openviking_agent.temporal.models import (
    ACTION_COMPLETE,
    PERMIT_STATE_GRANTED,
    PERMIT_STATE_QUEUED,
    PERMIT_STATE_REJECTED,
    POLICY_FAIR,
    POLICY_FIFO,
    STATUS_SUCCEEDED,
    TASK_QUEUE,
    DecideInput,
    Decision,
    DecisionResult,
    PermitAck,
    PermitRelease,
    PermitRequest,
    SchedulerConfig,
    SchedulerStateView,
)
from openviking_agent.temporal.scheduler import (
    SchedulerConfigMismatchError,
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


@workflow.defn(sandboxed=False)
class PolicyAckSinkWorkflow:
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


@dataclass
class StreamResult:
    """Grant order, final scheduler view and sink acks of one stream run."""

    scheduler_id: str
    order: list[tuple[str, int]]
    view: SchedulerStateView
    acks: dict[str, list[PermitAck]]


async def _view(client, scheduler_id: str) -> SchedulerStateView:
    return await client.get_workflow_handle(scheduler_id).query(
        SchedulerWorkflow.get_scheduler_state
    )


async def _view_where(client, scheduler_id: str, predicate):
    view = await _view(client, scheduler_id)
    return view if predicate(view) else None


async def _sink_acks(client, job_id: str) -> list[PermitAck]:
    return await client.get_workflow_handle(job_id).query(
        PolicyAckSinkWorkflow.get_acks
    )


async def _ack_where(client, job_id: str, step: int, state: str):
    acks = await _sink_acks(client, job_id)
    matches = [
        ack
        for ack in acks
        if ack.job_id == job_id and ack.step_number == step and ack.state == state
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
            PolicyAckSinkWorkflow.run, id=job_id, task_queue=task_queue
        )


async def _stop_sinks(client, job_ids: list[str]) -> None:
    """Terminate the test sink workflows so a later run can reuse the ids."""
    for job_id in job_ids:
        with contextlib.suppress(Exception):
            await client.get_workflow_handle(job_id).terminate("test cleanup")


def _grant_logs(caplog, scheduler_id: str) -> list[dict]:
    """Scheduler ``slot_granted`` log payloads for one scheduler, in order."""
    grants: list[dict] = []
    for record in caplog.records:
        if record.name != "temporalio.workflow":
            continue
        try:
            payload = json.loads(record.getMessage())
        except ValueError:
            continue
        if (
            payload.get("component") == "scheduler"
            and payload.get("event") == "slot_granted"
            and payload.get("workflow_id") == scheduler_id
        ):
            grants.append(payload)
    return grants


def _grant_order(caplog, scheduler_id: str) -> list[tuple[str, int]]:
    return [
        (payload["job_id"], payload["step_number"])
        for payload in _grant_logs(caplog, scheduler_id)
    ]


async def _run_serial_stream(
    client,
    task_queue: str,
    caplog,
    *,
    policy: str,
    requests: list[tuple[str, str, int]],
    per_user_limit: int = 1,
    queue_limit: int = 32,
    priorities: dict[tuple[str, int], int] | None = None,
) -> StreamResult:
    """Run one request stream with ``total_limit=1`` and return the grant order.

    All requests are enqueued first (in the given order); after each grant the
    single active permit is released so the scheduler grants the next queued
    request. The grant order is read from the scheduler's ``slot_granted``
    structured logs, which are emitted synchronously in grant order.
    """
    config = SchedulerConfig(
        total_limit=1,
        per_user_limit=per_user_limit,
        queue_limit=queue_limit,
        tick_seconds=0.1,
        policy=policy,
    )
    job_ids = sorted({job_id for job_id, _, _ in requests})
    priorities = priorities or {}
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[SchedulerWorkflow, PolicyAckSinkWorkflow],
    ):
        scheduler = await ensure_scheduler(client, config, task_queue=task_queue)
        sid = scheduler.id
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
        expected = 1
        await fault_harness.wait_until(
            lambda: len(_grant_logs(caplog, sid)) >= expected,
            timeout=15,
            description=f"{policy}: first grant",
        )
        for _ in range(len(requests) - 1):
            view = await _view(client, sid)
            active = view.active_permits[0]
            await _release(
                client,
                sid,
                job_id=active.job_id,
                tenant_id=active.tenant_id,
                step=active.step_number,
            )
            expected += 1
            await fault_harness.wait_until(
                lambda expected=expected: len(_grant_logs(caplog, sid)) >= expected,
                timeout=15,
                description=f"{policy}: grant {expected}",
            )
        view = await _view(client, sid)
        active = view.active_permits[0]
        await _release(
            client,
            sid,
            job_id=active.job_id,
            tenant_id=active.tenant_id,
            step=active.step_number,
        )
        final = await fault_harness.wait_until(
            lambda: _view_where(
                client, sid, lambda v: v.active_total == 0 and v.queue_length == 0
            ),
            timeout=15,
            description=f"{policy}: all permits released",
        )
        acks = {job_id: await _sink_acks(client, job_id) for job_id in job_ids}
        await _stop_sinks(client, job_ids)
        return StreamResult(
            scheduler_id=sid,
            order=_grant_order(caplog, sid),
            view=final,
            acks=acks,
        )


async def _run_scheduled_stream(
    client,
    task_queue: str,
    caplog,
    *,
    policy: str,
    requests: list[tuple[str, str, int]],
    release_schedule: list[tuple[str, int]],
    total_limit: int,
    per_user_limit: int,
    queue_limit: int = 32,
) -> StreamResult:
    """Run one request stream with ``total_limit > 1`` and a release schedule.

    All requests are enqueued first; the initial grants fill ``total_limit``.
    Each release in ``release_schedule`` frees one slot and the scheduler
    grants the next queued request (if any). Remaining active permits are
    released at the end.
    """
    config = SchedulerConfig(
        total_limit=total_limit,
        per_user_limit=per_user_limit,
        queue_limit=queue_limit,
        tick_seconds=0.1,
        policy=policy,
    )
    job_ids = sorted({job_id for job_id, _, _ in requests})
    tenant_by_job = {job_id: tenant_id for job_id, tenant_id, _ in requests}
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[SchedulerWorkflow, PolicyAckSinkWorkflow],
    ):
        scheduler = await ensure_scheduler(client, config, task_queue=task_queue)
        sid = scheduler.id
        await _start_sinks(client, task_queue, job_ids)
        for job_id, tenant_id, step in requests:
            await _request(client, sid, job_id=job_id, tenant_id=tenant_id, step=step)
        expected = min(total_limit, len(requests))
        await fault_harness.wait_until(
            lambda: len(_grant_logs(caplog, sid)) >= expected,
            timeout=15,
            description=f"{policy}: initial grants",
        )
        for index, (job_id, step) in enumerate(release_schedule, start=1):
            await _release(
                client,
                sid,
                job_id=job_id,
                tenant_id=tenant_by_job[job_id],
                step=step,
            )
            expected = min(len(requests), total_limit + index)
            await fault_harness.wait_until(
                lambda expected=expected: len(_grant_logs(caplog, sid)) >= expected,
                timeout=15,
                description=f"{policy}: grant after release {index}",
            )
        view = await _view(client, sid)
        for permit in view.active_permits:
            await _release(
                client,
                sid,
                job_id=permit.job_id,
                tenant_id=permit.tenant_id,
                step=permit.step_number,
            )
        final = await fault_harness.wait_until(
            lambda: _view_where(
                client, sid, lambda v: v.active_total == 0 and v.queue_length == 0
            ),
            timeout=15,
            description=f"{policy}: all permits released",
        )
        acks = {job_id: await _sink_acks(client, job_id) for job_id in job_ids}
        await _stop_sinks(client, job_ids)
        return StreamResult(
            scheduler_id=sid,
            order=_grant_order(caplog, sid),
            view=final,
            acks=acks,
        )


@pytest.mark.asyncio
async def test_fair_policy_round_robin_order_is_deterministic(temporal_env, caplog):
    """Fair: round-robin across tenants, FIFO within a tenant.

    Same request stream and same limits under both policies: the fair policy
    serves tenant-c before tenant-a's third request, while FIFO serves the
    oldest eligible request first.
    """
    client = temporal_env.client
    requests = [
        ("job-a1", "tenant-a", 0),
        ("job-a2", "tenant-a", 0),
        ("job-b1", "tenant-b", 0),
        ("job-a3", "tenant-a", 0),
        ("job-c1", "tenant-c", 0),
    ]
    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        fair = await _run_serial_stream(
            client,
            fault_harness.unique_task_queue(),
            caplog,
            policy=POLICY_FAIR,
            requests=requests,
        )
        fifo = await _run_serial_stream(
            client,
            fault_harness.unique_task_queue(),
            caplog,
            policy=POLICY_FIFO,
            requests=requests,
        )
    assert fair.order == [
        ("job-a1", 0),
        ("job-a2", 0),
        ("job-b1", 0),
        ("job-c1", 0),
        ("job-a3", 0),
    ]
    assert fifo.order == [
        ("job-a1", 0),
        ("job-a2", 0),
        ("job-b1", 0),
        ("job-a3", 0),
        ("job-c1", 0),
    ]
    assert fair.view.config.policy == POLICY_FAIR
    assert fifo.view.config.policy == POLICY_FIFO
    for result in (fair, fifo):
        assert result.view.counters.grants_total == 5
        assert result.view.counters.grants_by_user == {
            "tenant-a": 3,
            "tenant-b": 1,
            "tenant-c": 1,
        }
        assert result.view.counters.max_active_total == 1
        assert result.view.counters.max_active_by_user == {
            "tenant-a": 1,
            "tenant-b": 1,
            "tenant-c": 1,
        }


@pytest.mark.asyncio
async def test_fifo_policy_keeps_per_user_limit_and_original_positions(
    temporal_env, caplog
):
    """FIFO keeps ``per_user_limit`` and leaves ineligible requests in place.

    With ``total_limit=2`` and ``per_user_limit=1``, tenant-a's queued
    requests are skipped while tenant-a holds a permit; they stay in their
    original queue position and are granted once tenant-a has capacity.
    """
    client = temporal_env.client
    requests = [
        ("job-a1", "tenant-a", 0),
        ("job-b1", "tenant-b", 0),
        ("job-a2", "tenant-a", 0),
        ("job-a3", "tenant-a", 0),
        ("job-b2", "tenant-b", 0),
        ("job-c1", "tenant-c", 0),
    ]
    release_schedule = [
        ("job-a1", 0),
        ("job-b1", 0),
        ("job-a2", 0),
        ("job-b2", 0),
    ]
    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        fifo = await _run_scheduled_stream(
            client,
            fault_harness.unique_task_queue(),
            caplog,
            policy=POLICY_FIFO,
            requests=requests,
            release_schedule=release_schedule,
            total_limit=2,
            per_user_limit=1,
        )
        fair = await _run_scheduled_stream(
            client,
            fault_harness.unique_task_queue(),
            caplog,
            policy=POLICY_FAIR,
            requests=requests,
            release_schedule=release_schedule,
            total_limit=2,
            per_user_limit=1,
        )
    assert fifo.order == [
        ("job-a1", 0),
        ("job-b1", 0),
        ("job-a2", 0),
        ("job-b2", 0),
        ("job-a3", 0),
        ("job-c1", 0),
    ]
    assert fair.order == [
        ("job-a1", 0),
        ("job-b1", 0),
        ("job-a2", 0),
        ("job-b2", 0),
        ("job-c1", 0),
        ("job-a3", 0),
    ]
    for result in (fifo, fair):
        assert result.view.counters.grants_total == 6
        assert result.view.counters.max_active_total == 2
        assert all(
            count <= 1 for count in result.view.counters.max_active_by_user.values()
        )
    # job-a3 was enqueued fourth (sequence 3) and stayed in its original
    # position while tenant-a was at its per-user limit.
    queued_a3 = [
        ack for ack in fifo.acks["job-a3"] if ack.state == PERMIT_STATE_QUEUED
    ]
    assert queued_a3
    assert queued_a3[0].enqueue_sequence == 3
    assert queued_a3[0].queue_position == 2


@pytest.mark.asyncio
async def test_fair_policy_skips_tenant_at_per_user_limit(temporal_env, caplog):
    """A tenant at its per-user limit is skipped, not blocking other tenants."""
    client = temporal_env.client
    requests = [
        ("job-a1", "tenant-a", 0),
        ("job-b1", "tenant-b", 0),
        ("job-a2", "tenant-a", 0),
        ("job-a3", "tenant-a", 0),
        ("job-c1", "tenant-c", 0),
    ]
    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        result = await _run_scheduled_stream(
            client,
            fault_harness.unique_task_queue(),
            caplog,
            policy=POLICY_FAIR,
            requests=requests,
            release_schedule=[("job-b1", 0), ("job-a1", 0), ("job-a2", 0)],
            total_limit=2,
            per_user_limit=1,
        )
    # tenant-a is at its limit when job-b1 is released, so tenant-c is granted
    # ahead of tenant-a's queued requests; tenant-a's head follows after.
    assert result.order == [
        ("job-a1", 0),
        ("job-b1", 0),
        ("job-c1", 0),
        ("job-a2", 0),
        ("job-a3", 0),
    ]
    assert result.view.counters.grants_total == 5
    assert all(
        count <= 1 for count in result.view.counters.max_active_by_user.values()
    )
    # When job-c1 was granted, tenant-a was at its per-user limit (job-a1
    # active) and its queued requests were skipped.
    grants = _grant_logs(caplog, result.scheduler_id)
    c1_grant = next(
        payload
        for payload in grants
        if payload["job_id"] == "job-c1" and payload["step_number"] == 0
    )
    assert c1_grant["active_by_user"] == {"tenant-a": 1, "tenant-c": 1}
    assert c1_grant["policy"] == POLICY_FAIR


@pytest.mark.asyncio
async def test_heavy_tenant_does_not_starve_light_tenants(temporal_env, caplog):
    """A heavy tenant's backlog cannot indefinitely displace other tenants.

    Ten heavy requests are enqueued before any light request. Under the fair
    policy each light tenant is granted after at most two heavy grants (one
    round), while FIFO serves all ten heavy requests first.
    """
    client = temporal_env.client
    requests = [
        (f"job-a{index}", "tenant-a", 0) for index in range(1, 11)
    ] + [
        ("job-b1", "tenant-b", 0),
        ("job-b2", "tenant-b", 0),
        ("job-c1", "tenant-c", 0),
        ("job-c2", "tenant-c", 0),
    ]
    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        fair = await _run_serial_stream(
            client,
            fault_harness.unique_task_queue(),
            caplog,
            policy=POLICY_FAIR,
            requests=requests,
        )
        fifo = await _run_serial_stream(
            client,
            fault_harness.unique_task_queue(),
            caplog,
            policy=POLICY_FIFO,
            requests=requests,
        )
    assert fair.order == [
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
    assert fifo.order == [
        (f"job-a{index}", 0) for index in range(1, 11)
    ] + [
        ("job-b1", 0),
        ("job-b2", 0),
        ("job-c1", 0),
        ("job-c2", 0),
    ]
    # Fairness property: each light tenant's first grant happens before the
    # heavy tenant's third grant, i.e. after at most one heavy grant per round.
    heavy_third = fair.order.index(("job-a3", 0))
    for light in (("job-b1", 0), ("job-c1", 0)):
        index = fair.order.index(light)
        assert index < heavy_third
        heavy_before = sum(
            1 for job_id, _ in fair.order[:index] if job_id.startswith("job-a")
        )
        assert heavy_before <= 2
    # FIFO contrast: the light tenants wait behind all ten heavy requests.
    assert fifo.order.index(("job-b1", 0)) == 10
    assert fifo.order.index(("job-c1", 0)) == 12
    assert fair.view.counters.grants_by_user == {
        "tenant-a": 10,
        "tenant-b": 2,
        "tenant-c": 2,
    }
    assert set(fair.view.counters.max_wait_seconds_by_user) == {
        "tenant-a",
        "tenant-b",
        "tenant-c",
    }
    assert max(fair.view.counters.max_wait_seconds_by_user.values()) == pytest.approx(
        fair.view.counters.max_wait_seconds
    )



@pytest.mark.asyncio
async def test_priority_is_carried_but_not_interpreted(temporal_env, caplog):
    """``JobInput.priority`` is carried but not interpreted: all jobs are equal.

    The fair policy keeps the equal-priority round-robin order and FIFO within
    a tenant regardless of the priority values, so no aging/starvation
    protection for priorities is needed. The priority is still recorded in the
    scheduler logs and the active permit.
    """
    client = temporal_env.client
    requests = [
        ("job-a1", "tenant-a", 0),
        ("job-a2", "tenant-a", 0),
        ("job-a3", "tenant-a", 0),
        ("job-b1", "tenant-b", 0),
        ("job-c1", "tenant-c", 0),
    ]
    priorities = {
        ("job-a1", 0): 0,
        ("job-a2", 0): 100,
        ("job-a3", 0): 1000,
        ("job-b1", 0): -100,
        ("job-c1", 0): 50,
    }
    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        result = await _run_serial_stream(
            client,
            fault_harness.unique_task_queue(),
            caplog,
            policy=POLICY_FAIR,
            requests=requests,
            priorities=priorities,
        )
    # Same order as with equal priorities: a high-priority tenant-a request
    # does not jump ahead of tenant-b/tenant-c, and within tenant-a the FIFO
    # order by enqueue_sequence is kept (a2 before a3 despite 100 < 1000).
    assert result.order == [
        ("job-a1", 0),
        ("job-a2", 0),
        ("job-b1", 0),
        ("job-c1", 0),
        ("job-a3", 0),
    ]
    grants = _grant_logs(caplog, result.scheduler_id)
    assert [payload["priority"] for payload in grants] == [0, 100, -100, 50, 1000]
    assert all(payload["policy"] == POLICY_FAIR for payload in grants)



@pytest.mark.asyncio
async def test_fair_policy_pointer_survives_continue_as_new(temporal_env, caplog):
    """The round-robin pointer is part of the Continue-As-New snapshot."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1,
        per_user_limit=1,
        queue_limit=10,
        tick_seconds=0.05,
        continue_as_new_history_length=100,
        policy=POLICY_FAIR,
    )
    requests = [
        ("job-a1", "tenant-a", 0),
        ("job-a2", "tenant-a", 0),
        ("job-a3", "tenant-a", 0),
        ("job-b1", "tenant-b", 0),
        ("job-c1", "tenant-c", 0),
    ]
    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[SchedulerWorkflow, PolicyAckSinkWorkflow],
        ):
            scheduler = await ensure_scheduler(client, config, task_queue=task_queue)
            sid = scheduler.id
            await _start_sinks(
                client, task_queue, [job_id for job_id, _, _ in requests]
            )
            for job_id, tenant_id, step in requests:
                await _request(
                    client, sid, job_id=job_id, tenant_id=tenant_id, step=step
                )
            await fault_harness.wait_until(
                lambda: len(_grant_logs(caplog, sid)) >= 1,
                timeout=15,
                description="job-a1 granted",
            )
            await _release(client, sid, job_id="job-a1", tenant_id="tenant-a", step=0)
            await fault_harness.wait_until(
                lambda: len(_grant_logs(caplog, sid)) >= 2,
                timeout=15,
                description="job-a2 granted",
            )
            before = await _view(client, sid)
            assert before.policy_state.rr_ring == [
                "tenant-a",
                "tenant-b",
                "tenant-c",
            ]
            assert before.policy_state.rr_pointer == 1
            handle = client.get_workflow_handle(sid)
            run_id = (await handle.describe()).run_id

            async def continued():
                description = await handle.describe()
                return description if description.run_id != run_id else None

            await fault_harness.wait_until(
                continued, timeout=30, description="scheduler Continue-As-New"
            )
            view = await fault_harness.wait_until(
                lambda: _view_where(
                    client,
                    sid,
                    lambda v: v.active_total == 1
                    and v.queue_length == 3
                    and v.policy_state.rr_pointer == 1,
                ),
                timeout=15,
                description="policy state rebuilt after Continue-As-New",
            )
            assert view.config == config
            assert view.policy_state.rr_ring == [
                "tenant-a",
                "tenant-b",
                "tenant-c",
            ]
            assert view.policy_state.rr_pointer == 1
            assert [permit.permit_id for permit in view.active_permits] == [
                "job-a2:0"
            ]
            assert [item.permit_id for item in view.queued] == [
                "job-a3:0",
                "job-b1:0",
                "job-c1:0",
            ]
            # The next grant follows the preserved pointer: tenant-b, not
            # tenant-a's next queued request.
            await _release(client, sid, job_id="job-a2", tenant_id="tenant-a", step=0)
            await fault_harness.wait_until(
                lambda: len(_grant_logs(caplog, sid)) >= 3,
                timeout=15,
                description="job-b1 granted after Continue-As-New",
            )
            assert _grant_order(caplog, sid)[2] == ("job-b1", 0)
            await _release(client, sid, job_id="job-b1", tenant_id="tenant-b", step=0)
            await fault_harness.wait_until(
                lambda: len(_grant_logs(caplog, sid)) >= 4,
                timeout=15,
                description="job-c1 granted",
            )
            await _release(client, sid, job_id="job-c1", tenant_id="tenant-c", step=0)
            await fault_harness.wait_until(
                lambda: len(_grant_logs(caplog, sid)) >= 5,
                timeout=15,
                description="job-a3 granted",
            )
            await _release(client, sid, job_id="job-a3", tenant_id="tenant-a", step=0)
            final = await fault_harness.wait_until(
                lambda: _view_where(
                    client, sid, lambda v: v.active_total == 0 and v.queue_length == 0
                ),
                timeout=15,
                description="all permits released",
            )
    assert _grant_order(caplog, sid) == [
        ("job-a1", 0),
        ("job-a2", 0),
        ("job-b1", 0),
        ("job-c1", 0),
        ("job-a3", 0),
    ]
    assert final.counters.grants_total == 5



@pytest.mark.asyncio
async def test_policy_mismatch_is_rejected(temporal_env):
    """The scheduler and the caller must agree on the immutable policy."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[SchedulerWorkflow],
    ):
        scheduler = await ensure_scheduler(
            client,
            SchedulerConfig(policy=POLICY_FAIR, tick_seconds=0.1),
            task_queue=task_queue,
        )
        view = await _view(client, scheduler.id)
        assert view.config.policy == POLICY_FAIR
        with pytest.raises(SchedulerConfigMismatchError) as exc_info:
            await ensure_scheduler(
                client,
                SchedulerConfig(policy=POLICY_FIFO, tick_seconds=0.1),
                task_queue=task_queue,
            )
        assert exc_info.value.existing.policy == POLICY_FAIR
        assert exc_info.value.requested.policy == POLICY_FIFO
        # Re-using the same policy is accepted and returns the same scheduler.
        same = await ensure_scheduler(
            client,
            SchedulerConfig(policy=POLICY_FAIR, tick_seconds=0.1),
            task_queue=task_queue,
        )
        assert same.id == scheduler.id


@pytest.mark.asyncio
async def test_cli_policy_selects_scheduler_policy_and_rejects_mismatch(
    temporal_env, storage_env: Path, monkeypatch, capsys
):
    """The CLI and the scheduler see the same policy setting."""
    client = temporal_env.client
    monkeypatch.setenv("TEMPORAL_ADDRESS", fault_harness.env_address(temporal_env))
    scheduler_id = f"scheduler-cli-{uuid.uuid4().hex[:8]}"
    assert (
        starter._parse_args(["create", "Who is the individual?"]).policy == POLICY_FAIR
    )
    assert (
        starter._parse_args(
            ["create", "Who is the individual?", "--policy", POLICY_FIFO]
        ).policy
        == POLICY_FIFO
    )
    async with Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[SchedulerWorkflow],
    ):
        code = await starter.main(
            [
                "create",
                "Who is the individual?",
                "--tenant",
                "tenant-cli",
                "--idempotency-key",
                "cli-policy-1",
                "--policy",
                POLICY_FIFO,
                "--scheduler-id",
                scheduler_id,
            ]
        )
        assert code == 0
        view = await _view(client, scheduler_id)
        assert view.config.policy == POLICY_FIFO
        with pytest.raises(SystemExit) as exc_info:
            await starter.main(
                [
                    "create",
                    "Who is the individual?",
                    "--tenant",
                    "tenant-cli",
                    "--idempotency-key",
                    "cli-policy-2",
                    "--policy",
                    POLICY_FAIR,
                    "--scheduler-id",
                    scheduler_id,
                ]
            )
        assert "already exists with configuration" in str(exc_info.value)



@pytest.mark.asyncio
@pytest.mark.parametrize("policy", [POLICY_FAIR, POLICY_FIFO])
async def test_queue_limit_dedup_and_release_hold_under_both_policies(
    temporal_env, caplog, policy
):
    """Stage 2 admission, dedup and release behavior is policy-independent."""
    client = temporal_env.client
    task_queue = fault_harness.unique_task_queue()
    config = SchedulerConfig(
        total_limit=1,
        per_user_limit=1,
        queue_limit=1,
        tick_seconds=0.1,
        policy=policy,
    )
    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[SchedulerWorkflow, PolicyAckSinkWorkflow],
        ):
            scheduler = await ensure_scheduler(client, config, task_queue=task_queue)
            sid = scheduler.id
            await _start_sinks(client, task_queue, ["job-a", "job-b", "job-c"])
            await _request(client, sid, job_id="job-a", tenant_id="tenant-a", step=0)
            await fault_harness.wait_until(
                lambda: _ack_where(client, "job-a", 0, PERMIT_STATE_GRANTED),
                timeout=15,
                description=f"{policy}: job-a granted",
            )
            await _request(client, sid, job_id="job-b", tenant_id="tenant-b", step=0)
            await fault_harness.wait_until(
                lambda: _ack_where(client, "job-b", 0, PERMIT_STATE_QUEUED),
                timeout=15,
                description=f"{policy}: job-b queued",
            )
            await _request(client, sid, job_id="job-c", tenant_id="tenant-c", step=0)
            rejected = await fault_harness.wait_until(
                lambda: _ack_where(client, "job-c", 0, PERMIT_STATE_REJECTED),
                timeout=15,
                description=f"{policy}: job-c rejected",
            )
            assert rejected.reason == "queue_full"
            view = await _view(client, sid)
            assert view.queue_length == 1
            assert view.active_total == 1
            assert view.active_steps == 1
            assert view.counters.rejected_total == 1
            assert view.counters.rejections_by_user == {"tenant-c": 1}
            # Duplicate request returns the stored ack and never re-grants.
            grants_before = view.counters.grants_total
            await _request(client, sid, job_id="job-a", tenant_id="tenant-a", step=0)
            await fault_harness.wait_until(
                lambda: _ack_count(client, "job-a", 2),
                timeout=15,
                description=f"{policy}: duplicate ack",
            )
            view = await _view(client, sid)
            assert view.counters.grants_total == grants_before
            assert view.counters.duplicate_requests_total == 1
            # Release job-a: job-b is granted; a duplicate release is ignored.
            await _release(client, sid, job_id="job-a", tenant_id="tenant-a", step=0)
            await fault_harness.wait_until(
                lambda: _ack_where(client, "job-b", 0, PERMIT_STATE_GRANTED),
                timeout=15,
                description=f"{policy}: job-b granted after release",
            )
            await _release(client, sid, job_id="job-a", tenant_id="tenant-a", step=0)
            view = await fault_harness.wait_until(
                lambda: _view_where(
                    client, sid, lambda v: v.counters.duplicate_releases_total >= 1
                ),
                timeout=15,
                description=f"{policy}: duplicate release ignored",
            )
            assert view.counters.duplicate_releases_total == 1
            assert view.active_total == 1
            assert [permit.permit_id for permit in view.active_permits] == ["job-b:0"]
            await _release(client, sid, job_id="job-b", tenant_id="tenant-b", step=0)
            final = await fault_harness.wait_until(
                lambda: _view_where(
                    client, sid, lambda v: v.active_total == 0 and v.queue_length == 0
                ),
                timeout=15,
                description=f"{policy}: all permits released",
            )
            assert final.counters.grants_total == 2
            assert final.counters.released_total == 2
            assert final.config.policy == policy



async def _run_job_stream(
    client,
    task_queue: str,
    caplog,
    *,
    policy: str,
    jobs: list,
) -> StreamResult:
    """Run the same job stream through ``AgentJobWorkflow`` under one policy.

    Each job completes in one step. The first job's ``decide_next_action`` is
    gated so it holds the only permit while the other jobs are enqueued; the
    test waits until the scheduler has processed each permit request, so the
    enqueue order is deterministic. The job Workflow contract is unchanged:
    the policy is scheduler-side only.
    """
    config = SchedulerConfig(
        total_limit=1,
        per_user_limit=1,
        queue_limit=10,
        tick_seconds=0.1,
        policy=policy,
    )
    gate = asyncio.Event()
    first_job = jobs[0]
    _GATES[first_job.job_id] = gate
    try:
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow, SchedulerWorkflow],
            activities=[gated_complete_decide, save_final_report, publish_report],
        ):
            scheduler = await ensure_scheduler(client, config, task_queue=task_queue)
            sid = scheduler.id
            handles = []
            for job in jobs:
                handle = await client.start_workflow(
                    AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
                )
                handles.append(handle)
                await fault_harness.wait_until(
                    lambda job_id=job.job_id: _view_where(
                        client, sid, lambda v: job_id in v.job_high_water
                    ),
                    timeout=15,
                    description=f"{policy}: {job.job_id} request processed",
                )
            # The first job holds the only permit while the rest are queued.
            queued = await _view(client, sid)
            assert queued.active_total == 1
            assert queued.queue_length == len(jobs) - 1
            gate.set()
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
                    and v.counters.completed_jobs_total == len(jobs),
                ),
                timeout=15,
                description=f"{policy}: all jobs finished",
            )
            return StreamResult(
                scheduler_id=sid,
                order=_grant_order(caplog, sid),
                view=view,
                acks={},
            )
    finally:
        _GATES.pop(first_job.job_id, None)


@pytest.mark.asyncio
async def test_end_to_end_fair_and_fifo_with_same_job_stream(
    temporal_env, storage_env: Path, caplog
):
    """Same job stream and resources: only the scheduler policy differs."""
    client = temporal_env.client
    jobs = [
        fault_harness.make_job(
            job_id="job-a1", tenant_id="tenant-a", deadline_seconds=60
        ),
        fault_harness.make_job(
            job_id="job-a2", tenant_id="tenant-a", deadline_seconds=60
        ),
        fault_harness.make_job(
            job_id="job-a3", tenant_id="tenant-a", deadline_seconds=60
        ),
        fault_harness.make_job(
            job_id="job-b1", tenant_id="tenant-b", deadline_seconds=60
        ),
        fault_harness.make_job(
            job_id="job-c1", tenant_id="tenant-c", deadline_seconds=60
        ),
    ]
    with caplog.at_level(logging.INFO, logger="temporalio.workflow"):
        fair = await _run_job_stream(
            client,
            fault_harness.unique_task_queue(),
            caplog,
            policy=POLICY_FAIR,
            jobs=jobs,
        )
        fifo = await _run_job_stream(
            client,
            fault_harness.unique_task_queue(),
            caplog,
            policy=POLICY_FIFO,
            jobs=jobs,
        )
    assert fair.order == [
        ("job-a1", 0),
        ("job-a2", 0),
        ("job-b1", 0),
        ("job-c1", 0),
        ("job-a3", 0),
    ]
    assert fifo.order == [
        ("job-a1", 0),
        ("job-a2", 0),
        ("job-a3", 0),
        ("job-b1", 0),
        ("job-c1", 0),
    ]
    for result in (fair, fifo):
        assert result.view.counters.completed_jobs_total == 5
        assert result.view.counters.grants_by_user == {
            "tenant-a": 3,
            "tenant-b": 1,
            "tenant-c": 1,
        }
        assert result.view.counters.max_active_total == 1

