"""The durable scheduler Workflow for Part 3 concurrency and admission control.

``SchedulerWorkflow`` is the single source of truth for the total concurrent
step limit, the per-user limit, admission and grant ordering. It owns durable
counters and the bounded pending queue in its Temporal Workflow history; there
is no external scheduler service or state store.

A logical step holds one permit from before its ``decide_next_action`` until
the step's follow-up Activities and ``StepRecord`` are done (step-boundary
scheduling). A job waiting for an approval event releases its permit before
``wait_condition`` and requests a new permit for the next step after the event
resumes.

Admission model (Stage 2): ``queue_limit`` counts pending permit requests only;
overflow is rejected with ``PermitAck(state="REJECTED", reason="queue_full")``
and the job ends ``FAILED`` with ``admission_rejected:queue_full``. A deferred
request is queued and the job stays ``RUNNING`` with ``admission_state="QUEUED"``
(observable via ``get_state``).

Permits are never auto-released on a timer while an Activity may still be
executing. ``lease_expires_at`` is recorded for observability only; an operator
can send an attested ``force_release_permit`` signal as an exceptional recovery
operation.

Grant order is selected by ``SchedulerConfig.policy`` (Stage 3):

- ``"fair"`` (default): equal-priority round-robin across tenants with queued
  requests, FIFO within each tenant (``_select_fair``). ``JobInput.priority``
  is carried but not interpreted, so all jobs are equal priority and no aging
  is needed. A heavy tenant cannot starve other tenants: each tenant gets at
  most one grant per round while it has queued work and is below
  ``per_user_limit``.
- ``"fifo"`` (comparison): one shared global queue, oldest eligible request by
  ``enqueue_sequence`` (``_select_fifo``). ``per_user_limit`` is kept so the
  comparison uses the same resources as the fair policy; a request from a
  tenant at its limit stays in its original position.

The policy state (``PolicyState.rr_ring``/``rr_pointer``) is part of the
Continue-As-New snapshot. The job Workflow contract is unchanged: the policy
is scheduler-side only. Temporal native Fairness is not implemented.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from temporalio import workflow
from temporalio.client import Client, WorkflowHandle
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError

with workflow.unsafe.imports_passed_through():
    from .models import (
        POLICY_FIFO,
        SCHEDULER_WORKFLOW_ID,
        TASK_QUEUE,
        ActivePermit,
        ForceReleasePermit,
        JobFinished,
        JobSchedulerState,
        PermitAck,
        PermitRelease,
        PermitRequest,
        SchedulerConfig,
        SchedulerCounters,
        SchedulerState,
        SchedulerStateView,
        scheduler_workflow_id,
    )
    from .observability import log_scheduler


class SchedulerConfigMismatchError(ValueError):
    """Raised when an existing scheduler has a different configuration."""

    def __init__(
        self, scheduler_id: str, existing: SchedulerConfig, requested: SchedulerConfig
    ) -> None:
        self.scheduler_id = scheduler_id
        self.existing = existing
        self.requested = requested
        super().__init__(
            f"scheduler {scheduler_id!r} already exists with configuration "
            f"{existing!r}, requested {requested!r}"
        )


@workflow.defn
class SchedulerWorkflow:
    """One durable Workflow execution per shared execution resource pool."""

    @workflow.init
    def __init__(self, initial: SchedulerState | None = None) -> None:
        # @workflow.init receives the run argument before any signal handler
        # can run, so an early signal never mutates a default state that the
        # run coroutine would later overwrite.
        self._state = initial or SchedulerState()
        # Acks produced by synchronous signal handlers are sent by the main
        # loop (handlers only mutate state; they never await).
        self._outbox: list[tuple[str, PermitAck]] = []
        self._dirty = False
        self._last_observed_time: datetime | None = None

    @workflow.run
    async def run(self, initial: SchedulerState | None = None) -> None:
        self._state.config.validate()
        while True:
            self._last_observed_time = workflow.now()
            self._dispatch()
            await self._drain_outbox()
            self._sample_queue_age()
            if self._should_continue_as_new():
                await workflow.wait_condition(workflow.all_handlers_finished)
                await self._drain_outbox()
                workflow.continue_as_new(self._state)
            self._dirty = False
            try:
                await workflow.wait_condition(
                    lambda: self._dirty,
                    timeout=timedelta(seconds=self._state.config.tick_seconds),
                )
            except TimeoutError:
                # Scheduler tick: refresh queue-age metrics and dispatch.
                pass
    # ------------------------------------------------------------------
    # Signals (synchronous; only mutate replay-derived state)
    # ------------------------------------------------------------------

    @workflow.signal
    def request_permit(self, request: PermitRequest) -> None:
        self._dirty = True
        state = self._state
        now = workflow.now()
        job = state.job_state.get(request.job_id)
        if job is None:
            job = JobSchedulerState(tenant_id=request.tenant_id)
            state.job_state[request.job_id] = job
        high_water = state.job_high_water.get(request.job_id, -1)
        if request.step_number <= high_water:
            self._log_duplicate_request(request, job)
            return
        if job.finished:
            log_scheduler(
                "late_request_ignored_after_finish",
                job_id=request.job_id,
                tenant_id=request.tenant_id,
                step_number=request.step_number,
                permit_id=request.permit_id,
                priority=request.priority,
                policy=state.config.policy,
                reason="job_finished",
            )
            return
        state.counters.requests_total += 1
        state.job_high_water[request.job_id] = request.step_number
        job.high_water_step = request.step_number
        active_by_user = self._active_by_user()
        can_grant_now = (
            len(state.active_permits) < state.config.total_limit
            and active_by_user.get(request.tenant_id, 0)
            < state.config.per_user_limit
        )
        # The queue limit bounds pending requests only. A request that can be
        # granted immediately never waits in the queue (so queue_limit=0 still
        # allows direct grants when capacity is available).
        if not can_grant_now and len(state.queued) >= state.config.queue_limit:
            self._reject_request(request, job, active_by_user)
            return
        self._enqueue_request(request, job, now)
        self._dispatch()
        # If the request is still waiting, acknowledge the queue position.
        if job.last_ack is None or job.last_ack.permit_id != request.permit_id:
            state.counters.max_queue_length = max(
                state.counters.max_queue_length, len(state.queued)
            )
            position = self._queue_position(request.permit_id)
            ack = PermitAck(
                permit_id=request.permit_id,
                job_id=request.job_id,
                tenant_id=request.tenant_id,
                step_number=request.step_number,
                state="QUEUED",
                queue_position=position,
                enqueue_sequence=state.enqueue_sequences.get(request.permit_id),
                reason="queued",
                active_total=len(state.active_permits),
                active_by_user=self._active_by_user(),
            )
            job.last_ack = ack
            job.status = "QUEUED"
            self._outbox.append((request.job_id, ack))
            log_scheduler(
                "admission_deferred",
                job_id=request.job_id,
                tenant_id=request.tenant_id,
                step_number=request.step_number,
                permit_id=request.permit_id,
                priority=request.priority,
                policy=state.config.policy,
                queue_length=len(state.queued),
                active_total=len(state.active_permits),
                active_by_user=self._active_by_user(),
                reason="queued",
                admission_state="QUEUED",
                queue_position=position,
            )

    @workflow.signal
    def release_permit(self, release: PermitRelease) -> None:
        self._dirty = True
        self._release(release, reason=release.reason)

    @workflow.signal
    def job_finished(self, finished: JobFinished) -> None:
        self._dirty = True
        state = self._state
        now = workflow.now()
        job = state.job_state.get(finished.job_id)
        if job is None:
            job = JobSchedulerState(
                tenant_id=finished.tenant_id,
                high_water_step=state.job_high_water.get(finished.job_id, -1),
            )
            state.job_state[finished.job_id] = job
        if job.finished:
            return
        # Defensive terminal cleanup: release any still-held permit/queued
        # request for this job (idempotent with the job's explicit release).
        for active in list(state.active_permits.values()):
            if active.job_id == finished.job_id:
                self._finish_active(active, "terminal", now)
        self._remove_queued_for_job(finished.job_id)
        self._dispatch()
        job.finished = True
        job.status = "COMPLETED"
        job.last_ack = None
        state.counters.completed_jobs_total += 1
        state.counters.completions_by_user[finished.tenant_id] = (
            state.counters.completions_by_user.get(finished.tenant_id, 0) + 1
        )
        state.counters.finished_by_status[finished.status] = (
            state.counters.finished_by_status.get(finished.status, 0) + 1
        )
        log_scheduler(
            "job_finished_processed",
            job_id=finished.job_id,
            tenant_id=finished.tenant_id,
            policy=state.config.policy,
            reason=finished.status,
            error=finished.error,
            steps_completed=finished.steps_completed,
            queue_length=len(state.queued),
            active_total=len(state.active_permits),
            active_by_user=self._active_by_user(),
        )


    @workflow.signal
    def force_release_permit(self, request: ForceReleasePermit) -> None:
        """Exceptional operator recovery; requires attestation and evidence."""
        self._dirty = True
        state = self._state
        now = workflow.now()
        if (
            not request.attested_stopped
            or not request.evidence
            or not request.operator
        ):
            state.counters.force_release_rejections_total += 1
            log_scheduler(
                "force_release_rejected",
                job_id=request.job_id,
                tenant_id=request.tenant_id,
                step_number=request.step_number,
                permit_id=request.permit_id,
                policy=state.config.policy,
                reason="attestation_or_evidence_missing",
            )
            return
        active = state.active_permits.get(request.permit_id)
        found = False
        if active is not None:
            self._finish_active(active, "force_release", now)
            found = True
        elif self._remove_queued_permit(request.permit_id):
            found = True
        if not found:
            state.counters.force_release_rejections_total += 1
            log_scheduler(
                "force_release_rejected",
                job_id=request.job_id,
                tenant_id=request.tenant_id,
                step_number=request.step_number,
                permit_id=request.permit_id,
                policy=state.config.policy,
                reason="permit_not_found",
            )
            return
        state.job_high_water[request.job_id] = max(
            state.job_high_water.get(request.job_id, -1), request.step_number
        )
        job = state.job_state.get(request.job_id)
        if job is not None:
            job.high_water_step = state.job_high_water[request.job_id]
        state.counters.force_releases_total += 1
        self._dispatch()
        log_scheduler(
            "force_release_recorded",
            job_id=request.job_id,
            tenant_id=request.tenant_id,
            step_number=request.step_number,
            permit_id=request.permit_id,
            policy=state.config.policy,
            reason="force_release",
            operator=request.operator,
            evidence=request.evidence,
            attested_stopped=request.attested_stopped,
            queue_length=len(state.queued),
            active_total=len(state.active_permits),
            active_by_user=self._active_by_user(),
        )

    @workflow.query
    def get_scheduler_state(self) -> SchedulerStateView:
        """Read-only snapshot of the scheduler state and counters.

        ``active_total``/``active_by_user`` (also exposed as
        ``SchedulerStateView.active_steps``) count granted/active permits, which
        is what the scheduler enforces and what the experiment reports as
        "active steps". They are not a count of physically executing
        Activities: the experiment measures executing Activities separately
        from the harness (normally ``executing_activities <= active_steps``,
        but a cancelled step's Activity may still run briefly after its permit
        is released). ``queue_length``/``queued`` are the pending permit
        requests, ``oldest_queued_age_seconds`` is the age of the oldest queued
        request, and ``counters`` carries grants, rejections, completions,
        waiting times and permit-held seconds (total and per user).
        """
        state = self._state
        now = workflow.now()
        if self._last_observed_time is not None and self._last_observed_time > now:
            now = self._last_observed_time
        active_permits = sorted(
            state.active_permits.values(), key=lambda item: item.permit_id
        )
        oldest_queued_age: float | None = None
        if state.queued:
            enqueued = [
                state.enqueued_at[item.permit_id]
                for item in state.queued
                if item.permit_id in state.enqueued_at
            ]
            if enqueued:
                oldest_queued_age = round(
                    max(0.0, (now - min(enqueued)).total_seconds()), 6
                )
        stale_permits = [
            permit.permit_id
            for permit in active_permits
            if permit.lease_expires_at <= now
        ]
        return SchedulerStateView(
            config=state.config,
            active_total=len(state.active_permits),
            active_by_user=self._active_by_user(),
            queue_length=len(state.queued),
            queued=sorted(
                state.queued,
                key=lambda item: state.enqueue_sequences.get(item.permit_id, 0),
            ),
            active_permits=active_permits,
            counters=_copy_counters(state.counters),
            policy_state=state.policy_state,
            job_high_water=dict(state.job_high_water),
            job_to_permit=dict(state.job_to_permit),
            next_enqueue_sequence=state.next_enqueue_sequence,
            oldest_queued_age_seconds=oldest_queued_age,
            stale_permits=stale_permits,
            rejected_total=state.counters.rejected_total,
            rejected_by_user=dict(state.counters.rejections_by_user),
        )


    # ------------------------------------------------------------------
    # Internal deterministic helpers
    # ------------------------------------------------------------------

    def _log_duplicate_request(
        self, request: PermitRequest, job: JobSchedulerState
    ) -> None:
        state = self._state
        state.counters.duplicate_requests_total += 1
        if job.last_ack is not None and job.last_ack.permit_id == request.permit_id:
            # Return the same ack for a duplicate request; never re-grant.
            self._outbox.append((request.job_id, job.last_ack))
            log_scheduler(
                "duplicate_request_resent",
                job_id=request.job_id,
                tenant_id=request.tenant_id,
                step_number=request.step_number,
                permit_id=request.permit_id,
                priority=request.priority,
                policy=state.config.policy,
                reason="duplicate_request",
                admission_state=job.last_ack.state,
                queue_length=len(state.queued),
                active_total=len(state.active_permits),
                active_by_user=self._active_by_user(),
            )
            return
        log_scheduler(
            "duplicate_request_ignored",
            job_id=request.job_id,
            tenant_id=request.tenant_id,
            step_number=request.step_number,
            permit_id=request.permit_id,
            priority=request.priority,
            policy=state.config.policy,
            reason="duplicate_request",
            queue_length=len(state.queued),
            active_total=len(state.active_permits),
            active_by_user=self._active_by_user(),
        )

    def _reject_request(
        self,
        request: PermitRequest,
        job: JobSchedulerState,
        active_by_user: dict[str, int],
    ) -> None:
        state = self._state
        ack = PermitAck(
            permit_id=request.permit_id,
            job_id=request.job_id,
            tenant_id=request.tenant_id,
            step_number=request.step_number,
            state="REJECTED",
            queue_position=None,
            enqueue_sequence=None,
            reason="queue_full",
            active_total=len(state.active_permits),
            active_by_user=active_by_user,
        )
        job.last_ack = ack
        job.status = "REJECTED"
        counters = state.counters
        counters.rejected_total += 1
        counters.rejections_by_user[request.tenant_id] = (
            counters.rejections_by_user.get(request.tenant_id, 0) + 1
        )
        if request.step_number == 0:
            counters.rejected_at_step_0 += 1
        else:
            counters.rejected_later += 1
        self._outbox.append((request.job_id, ack))
        log_scheduler(
            "permit_rejected",
            job_id=request.job_id,
            tenant_id=request.tenant_id,
            step_number=request.step_number,
            permit_id=request.permit_id,
            priority=request.priority,
            policy=state.config.policy,
            reason="queue_full",
            queue_length=len(state.queued),
            active_total=len(state.active_permits),
            active_by_user=active_by_user,
            admission_state="REJECTED",
            queue_position=None,
            wait_seconds=0.0,
        )

    def _enqueue_request(
        self, request: PermitRequest, job: JobSchedulerState, now: datetime
    ) -> None:
        state = self._state
        sequence = state.next_enqueue_sequence
        state.next_enqueue_sequence += 1
        state.queued.append(request)
        state.enqueue_sequences[request.permit_id] = sequence
        state.enqueued_at[request.permit_id] = now
        if request.job_id not in state.job_to_permit:
            state.job_to_permit[request.job_id] = request.permit_id
        state.permit_to_job[request.permit_id] = request.job_id
        job.status = "QUEUED"
        state.counters.queued_total += 1
        self._update_policy_ring()
        log_scheduler(
            "permit_requested",
            job_id=request.job_id,
            tenant_id=request.tenant_id,
            step_number=request.step_number,
            permit_id=request.permit_id,
            priority=request.priority,
            policy=state.config.policy,
            queue_length=len(state.queued),
            active_total=len(state.active_permits),
            active_by_user=self._active_by_user(),
            reason="request",
            admission_state="QUEUED",
            queue_position=self._queue_position(request.permit_id),
        )

    def _queue_position(self, permit_id: str) -> int | None:
        state = self._state
        ordered = sorted(
            state.queued,
            key=lambda item: state.enqueue_sequences.get(item.permit_id, 0),
        )
        for index, item in enumerate(ordered):
            if item.permit_id == permit_id:
                return index + 1
        return None


    def _dispatch(self) -> None:
        """Grant queued requests while limits allow (policy order)."""
        # Keep the round-robin ring in sync with the queue before selecting.
        # Idempotent: without ``next_tenant`` the pointer keeps pointing at the
        # same tenant (or at the tenant that followed it if it left the ring).
        self._update_policy_ring()
        while True:
            request = self._select_next_request()
            if request is None:
                return
            self._grant_request(request)

    def _select_next_request(self) -> PermitRequest | None:
        """Select the next queued request under ``SchedulerConfig.policy``.

        ``fair`` (default): equal-priority round-robin across tenants with
        queued requests, FIFO within each tenant (``_select_fair``). ``fifo``:
        one shared global queue, oldest eligible request by ``enqueue_sequence``
        (``_select_fifo``). Both keep ``per_user_limit`` and ``total_limit``;
        the total limit is checked before each grant.
        """
        state = self._state
        if len(state.active_permits) >= state.config.total_limit:
            return None
        if state.config.policy == POLICY_FIFO:
            return self._select_fifo()
        return self._select_fair()

    def _select_fair(self) -> PermitRequest | None:
        """Equal-priority round-robin across tenants, FIFO within a tenant.

        Exact rule (docs/part3-design.md §4): scan ``policy_state.rr_ring``
        from ``policy_state.rr_pointer``; the first tenant with a queued
        request and ``active_by_user[tenant] < per_user_limit`` is eligible;
        grant its head request (lowest ``enqueue_sequence``). ``rr_pointer`` is
        advanced to the next tenant in the ring when the grant is recorded
        (``_grant_request`` -> ``_update_policy_ring``). No weights, no aging
        and no ``round_grants``: ``JobInput.priority`` is carried but not
        interpreted, so all jobs are equal priority.
        """
        state = self._state
        ring = state.policy_state.rr_ring
        if not ring:
            return None
        active_by_user = self._active_by_user()
        queued_by_user = self._queued_by_user()
        start = state.policy_state.rr_pointer % len(ring)
        for offset in range(len(ring)):
            tenant = ring[(start + offset) % len(ring)]
            if active_by_user.get(tenant, 0) >= state.config.per_user_limit:
                continue
            requests = queued_by_user.get(tenant)
            if requests:
                return requests[0]
        return None

    def _select_fifo(self) -> PermitRequest | None:
        """Shared global FIFO queue: oldest eligible request by sequence.

        The per-user limit is kept in FIFO mode (controlled comparison with the
        same resources as the fair policy). A request from a tenant at its
        per-user limit stays in its original position and is skipped until the
        tenant has capacity again.
        """
        state = self._state
        active_by_user = self._active_by_user()
        for request in sorted(
            state.queued,
            key=lambda item: state.enqueue_sequences.get(item.permit_id, 0),
        ):
            if (
                active_by_user.get(request.tenant_id, 0)
                < state.config.per_user_limit
            ):
                return request
        return None

    def _queued_by_user(self) -> dict[str, list[PermitRequest]]:
        """Queued requests grouped by tenant, each list FIFO by sequence.

        Derived from the single global ``queued`` list (the authoritative
        queue) so the per-tenant view can never drift from it.
        """
        state = self._state
        grouped: dict[str, list[PermitRequest]] = {}
        for request in sorted(
            state.queued,
            key=lambda item: state.enqueue_sequences.get(item.permit_id, 0),
        ):
            grouped.setdefault(request.tenant_id, []).append(request)
        return grouped

    def _grant_request(self, request: PermitRequest) -> None:
        state = self._state
        now = workflow.now()
        if request in state.queued:
            state.queued.remove(request)
        # The tenant to consider next in the round-robin ring, computed from
        # the ring before this grant rebuilds it.
        next_tenant = self._next_rr_tenant(request.tenant_id)
        sequence = state.enqueue_sequences.get(request.permit_id, 0)
        enqueued_at = state.enqueued_at.get(request.permit_id)
        lease_seconds = state.config.max_step_duration_seconds
        permit = ActivePermit(
            permit_id=request.permit_id,
            job_id=request.job_id,
            tenant_id=request.tenant_id,
            step_number=request.step_number,
            enqueue_sequence=sequence,
            granted_at=now,
            lease_expires_at=now + timedelta(seconds=lease_seconds),
            priority=request.priority,
            enqueued_at=enqueued_at,
        )
        state.active_permits[permit.permit_id] = permit
        state.job_to_permit[request.job_id] = permit.permit_id
        state.permit_to_job[permit.permit_id] = request.job_id
        job = state.job_state.get(request.job_id)
        if job is not None:
            job.status = "ACTIVE"
            job.active_permit_id = permit.permit_id
        wait_seconds = 0.0
        if enqueued_at is not None:
            wait_seconds = max(0.0, (now - enqueued_at).total_seconds())
        counters = state.counters
        counters.grants_total += 1
        counters.grants_by_user[request.tenant_id] = (
            counters.grants_by_user.get(request.tenant_id, 0) + 1
        )
        counters.max_wait_seconds = max(counters.max_wait_seconds, wait_seconds)
        counters.max_wait_seconds_by_user[request.tenant_id] = max(
            counters.max_wait_seconds_by_user.get(request.tenant_id, 0.0),
            wait_seconds,
        )
        counters.wait_seconds_by_user[request.tenant_id] = (
            counters.wait_seconds_by_user.get(request.tenant_id, 0.0)
            + wait_seconds
        )
        active_by_user = self._active_by_user()
        counters.max_active_total = max(
            counters.max_active_total, len(state.active_permits)
        )
        for tenant, count in active_by_user.items():
            counters.max_active_by_user[tenant] = max(
                counters.max_active_by_user.get(tenant, 0), count
            )
        ack = PermitAck(
            permit_id=request.permit_id,
            job_id=request.job_id,
            tenant_id=request.tenant_id,
            step_number=request.step_number,
            state="GRANTED",
            queue_position=None,
            enqueue_sequence=sequence,
            reason="granted",
            active_total=len(state.active_permits),
            active_by_user=active_by_user,
            granted_at=now,
            wait_seconds=round(wait_seconds, 6),
        )
        if job is not None:
            job.last_ack = ack
        self._outbox.append((request.job_id, ack))
        self._update_policy_ring(next_tenant=next_tenant)
        log_scheduler(
            "slot_granted",
            job_id=request.job_id,
            tenant_id=request.tenant_id,
            step_number=request.step_number,
            permit_id=request.permit_id,
            priority=request.priority,
            policy=state.config.policy,
            queue_length=len(state.queued),
            active_total=len(state.active_permits),
            active_by_user=active_by_user,
            reason="granted",
            admission_state="GRANTED",
            queue_position=None,
            wait_seconds=round(wait_seconds, 6),
        )


    def _release(self, release: PermitRelease, *, reason: str) -> None:
        state = self._state
        now = workflow.now()
        active = state.active_permits.get(release.permit_id)
        if active is not None:
            self._finish_active(active, reason, now)
            state.job_high_water[release.job_id] = max(
                state.job_high_water.get(release.job_id, -1), release.step_number
            )
            job = state.job_state.get(release.job_id)
            if job is not None:
                job.high_water_step = state.job_high_water[release.job_id]
            log_scheduler(
                "slot_released",
                job_id=release.job_id,
                tenant_id=release.tenant_id,
                step_number=release.step_number,
                permit_id=release.permit_id,
                policy=state.config.policy,
                reason=reason,
                queue_length=len(state.queued),
                active_total=len(state.active_permits),
                active_by_user=self._active_by_user(),
                admission_state="NONE",
            )
            self._dispatch()
            return
        if self._remove_queued_permit(release.permit_id):
            state.job_high_water[release.job_id] = max(
                state.job_high_water.get(release.job_id, -1), release.step_number
            )
            job = state.job_state.get(release.job_id)
            if job is not None:
                job.high_water_step = state.job_high_water[release.job_id]
            log_scheduler(
                "queued_request_removed",
                job_id=release.job_id,
                tenant_id=release.tenant_id,
                step_number=release.step_number,
                permit_id=release.permit_id,
                policy=state.config.policy,
                reason=reason,
                queue_length=len(state.queued),
                active_total=len(state.active_permits),
                active_by_user=self._active_by_user(),
                admission_state="NONE",
            )
            self._dispatch()
            return
        # Duplicate/old release: never double-decrement.
        state.counters.duplicate_releases_total += 1
        log_scheduler(
            "duplicate_release_ignored",
            job_id=release.job_id,
            tenant_id=release.tenant_id,
            step_number=release.step_number,
            permit_id=release.permit_id,
            policy=state.config.policy,
            reason=reason,
            queue_length=len(state.queued),
            active_total=len(state.active_permits),
            active_by_user=self._active_by_user(),
        )

    def _finish_active(self, active: ActivePermit, reason: str, now: datetime) -> None:
        state = self._state
        state.active_permits.pop(active.permit_id, None)
        if state.job_to_permit.get(active.job_id) == active.permit_id:
            state.job_to_permit.pop(active.job_id, None)
        state.permit_to_job.pop(active.permit_id, None)
        state.enqueued_at.pop(active.permit_id, None)
        state.enqueue_sequences.pop(active.permit_id, None)
        job = state.job_state.get(active.job_id)
        if job is not None and job.active_permit_id == active.permit_id:
            job.active_permit_id = None
        held = max(0.0, (now - active.granted_at).total_seconds())
        counters = state.counters
        counters.released_total += 1
        counters.permit_held_seconds_by_user[active.tenant_id] = (
            counters.permit_held_seconds_by_user.get(active.tenant_id, 0.0) + held
        )
        counters.max_permit_held_seconds = max(
            counters.max_permit_held_seconds, held
        )
        log_scheduler(
            "permit_closed",
            job_id=active.job_id,
            tenant_id=active.tenant_id,
            step_number=active.step_number,
            permit_id=active.permit_id,
            priority=active.priority,
            policy=state.config.policy,
            reason=reason,
            permit_held_seconds=round(held, 6),
        )

    def _remove_queued_permit(self, permit_id: str) -> bool:
        state = self._state
        for request in list(state.queued):
            if request.permit_id != permit_id:
                continue
            state.queued.remove(request)
            if state.job_to_permit.get(request.job_id) == permit_id:
                state.job_to_permit.pop(request.job_id, None)
            state.permit_to_job.pop(permit_id, None)
            state.enqueued_at.pop(permit_id, None)
            state.enqueue_sequences.pop(permit_id, None)
            job = state.job_state.get(request.job_id)
            if job is not None and job.active_permit_id == permit_id:
                job.active_permit_id = None
            self._update_policy_ring()
            return True
        return False

    def _remove_queued_for_job(self, job_id: str) -> None:
        state = self._state
        for request in list(state.queued):
            if request.job_id == job_id:
                self._remove_queued_permit(request.permit_id)


    def _active_by_user(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for permit in self._state.active_permits.values():
            counts[permit.tenant_id] = counts.get(permit.tenant_id, 0) + 1
        return counts

    def _next_rr_tenant(self, granted_tenant: str) -> str | None:
        """Tenant after ``granted_tenant`` in the current round-robin ring."""
        policy = self._state.policy_state
        ring = policy.rr_ring
        if not ring:
            return None
        if granted_tenant in ring:
            index = ring.index(granted_tenant)
        else:
            index = policy.rr_pointer % len(ring)
        return ring[(index + 1) % len(ring)]

    def _update_policy_ring(self, *, next_tenant: str | None = None) -> None:
        """Rebuild the round-robin ring and keep ``rr_pointer`` on a tenant.

        ``rr_ring`` lists the tenants with queued requests in first-enqueue
        order (the order in which each tenant first appears in the queue by
        ``enqueue_sequence``). ``rr_pointer`` is the index of the next tenant
        to consider. After a grant, ``next_tenant`` is the tenant that follows
        the granted one in the old ring; without it the pointer keeps pointing
        at the same tenant when that tenant is still queued, or at the tenant
        that followed it when it left the ring. The ring and pointer are part
        of the Continue-As-New snapshot (``PolicyState``).
        """
        state = self._state
        policy = state.policy_state
        old_ring = list(policy.rr_ring)
        old_pointer = policy.rr_pointer % len(old_ring) if old_ring else 0
        if next_tenant is None and old_ring:
            next_tenant = old_ring[old_pointer]
        queued_tenants: list[str] = []
        for request in sorted(
            state.queued,
            key=lambda item: state.enqueue_sequences.get(item.permit_id, 0),
        ):
            if request.tenant_id not in queued_tenants:
                queued_tenants.append(request.tenant_id)
        ring = [tenant for tenant in old_ring if tenant in queued_tenants]
        for tenant in queued_tenants:
            if tenant not in ring:
                ring.append(tenant)
        policy.rr_ring = ring
        if not ring:
            policy.rr_pointer = 0
            return
        if next_tenant in ring:
            policy.rr_pointer = ring.index(next_tenant)
            return
        # The tenant we were about to consider left the ring: point at the
        # first tenant that followed it in the old ring and is still queued.
        if next_tenant in old_ring:
            start = old_ring.index(next_tenant)
            for offset in range(1, len(old_ring)):
                candidate = old_ring[(start + offset) % len(old_ring)]
                if candidate in ring:
                    policy.rr_pointer = ring.index(candidate)
                    return
        policy.rr_pointer = 0

    def _sample_queue_age(self) -> None:
        state = self._state
        if not state.queued:
            return
        enqueued = [
            state.enqueued_at[item.permit_id]
            for item in state.queued
            if item.permit_id in state.enqueued_at
        ]
        if not enqueued:
            return
        age = max(0.0, (workflow.now() - min(enqueued)).total_seconds())
        state.counters.max_observed_queue_age_seconds = max(
            state.counters.max_observed_queue_age_seconds, age
        )

    def _should_continue_as_new(self) -> bool:
        config = self._state.config
        info = workflow.info()
        if info.is_continue_as_new_suggested():
            return True
        if info.get_current_history_length() >= config.continue_as_new_history_length:
            return True
        return info.get_current_history_size() >= config.continue_as_new_history_size

    async def _drain_outbox(self) -> None:
        while self._outbox:
            job_id, ack = self._outbox.pop(0)
            handle = workflow.get_external_workflow_handle(job_id)
            try:
                await handle.signal("permit_ack", ack)
            except Exception as exc:  # noqa: BLE001 - delivery failure is not fatal
                log_scheduler(
                    "permit_ack_delivery_failed",
                    job_id=ack.job_id,
                    tenant_id=ack.tenant_id,
                    step_number=ack.step_number,
                    permit_id=ack.permit_id,
                    policy=self._state.config.policy,
                    reason="signal_failed",
                    error=str(exc),
                )



def _copy_counters(counters: SchedulerCounters) -> SchedulerCounters:
    copied = SchedulerCounters(**vars(counters))
    for name, value in vars(counters).items():
        if isinstance(value, dict):
            setattr(copied, name, dict(value))
    return copied


async def ensure_scheduler(
    client: Client,
    config: SchedulerConfig | None = None,
    *,
    task_queue: str = TASK_QUEUE,
    scheduler_id: str | None = None,
) -> WorkflowHandle:
    """Start or reuse the single scheduler Workflow for a resource pool.

    Uses ``USE_EXISTING`` / ``REJECT_DUPLICATE`` and verifies that an existing
    running scheduler has the same immutable configuration. Exactly one
    scheduler controls one task queue/Worker pool; the Workflow ID identifies
    the pool (derived from the task queue unless overridden).
    """
    config = config or SchedulerConfig()
    config.validate()
    resolved_id = scheduler_id or scheduler_workflow_id(task_queue)
    existing = True
    try:
        await client.get_workflow_handle(resolved_id).describe()
    except RPCError:
        existing = False
    try:
        handle = await client.start_workflow(
            SchedulerWorkflow.run,
            SchedulerState(config=config),
            id=resolved_id,
            task_queue=task_queue,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        )
    except WorkflowAlreadyStartedError as exc:
        raise RuntimeError(
            f"scheduler {resolved_id!r} is closed; use a new scheduler id "
            "or reconcile it explicitly"
        ) from exc
    if existing:
        view = await handle.query(SchedulerWorkflow.get_scheduler_state)
        if view.config != config:
            raise SchedulerConfigMismatchError(resolved_id, view.config, config)
    return handle


__all__ = [
    "SCHEDULER_WORKFLOW_ID",
    "SchedulerConfigMismatchError",
    "SchedulerWorkflow",
    "ensure_scheduler",
]

