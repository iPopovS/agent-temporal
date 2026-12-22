"""The durable agent-job Workflow.

The Workflow owns the job lifecycle: it initializes state, enforces the
deadline and step limit, calls the decision Activity, executes tools through
Activities, waits for approval, saves and publishes the report, and sets a
terminal status. It never performs LLM or document operations itself.

Workflow code is deterministic: it decides from recorded state, calls
Activities through :meth:`AgentJobWorkflow._call_activity`, waits with
:func:`temporalio.workflow.wait_condition` and reads the clock through
:func:`temporalio.workflow.now`. Random IDs, environment reads and all I/O
happen in Activities; log configuration happens in the Worker entry point.
Workflow logging goes through ``workflow.logger``, which the SDK suppresses
while replaying history.

Logical step contract
---------------------
One loop iteration is one logical step, identified by a 0-based
``step_number`` that is passed to every Activity of the step and recorded in
the Workflow logs. Before the Workflow launches the next logical step it
appends the serializable result of the finished step to its durable state:

* a tool step appends the AI decision message (when the decision returns), the
  tool ``MessageRecord`` (the content the next model turn needs to resume) and
  a ``StepRecord`` with the tool name, arguments, a bounded preview and the
  result length;
* an approval step appends its draft ``StepRecord`` with the draft URI as
  ``result_ref`` before it waits for the event;
* the final step appends the report ``StepRecord`` with the report URI as
  ``result_ref`` before the Workflow returns ``SUCCEEDED``.

``JobState`` lives in Workflow history and is rebuilt deterministically on
replay; completed Activity results are replayed rather than recomputed.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    is_cancelled_exception,
)
from temporalio.exceptions import TimeoutError as ActivityTimeoutError

with workflow.unsafe.imports_passed_through():
    from .activities import (
        decide_next_action,
        execute_tool,
        publish_report,
        save_draft,
        save_final_report,
    )
    from .models import (
        ACTION_CALL_TOOL,
        ACTION_COMPLETE,
        ACTION_REQUEST_APPROVAL,
        ACTIVITY_ERROR_CONFIGURATION,
        ACTIVITY_ERROR_INVALID_INPUT,
        ACTIVITY_ERROR_PERMISSION_DENIED,
        ADMISSION_GRANTED,
        ADMISSION_NONE,
        ADMISSION_QUEUED,
        ADMISSION_REJECTED,
        ALLOWED_TRANSITIONS,
        DECISION_APPROVED,
        DECISION_REJECTED,
        ERROR_ADMISSION_REJECTED,
        ERROR_APPROVAL_REJECTED,
        ERROR_CANCELLED,
        ERROR_DEADLINE_EXPIRED,
        ERROR_SCHEDULER_UNAVAILABLE,
        ERROR_STEP_LIMIT,
        EVENT_APPROVAL_RESPONSE,
        PERMIT_STATE_GRANTED,
        PERMIT_STATE_QUEUED,
        STATUS_CANCELLED,
        STATUS_FAILED,
        STATUS_QUEUED,
        STATUS_RUNNING,
        STATUS_SUCCEEDED,
        STATUS_TIMED_OUT,
        STATUS_WAITING_EVENT,
        TERMINAL_STATUSES,
        ApprovalEvent,
        DecideInput,
        Decision,
        DecisionResult,
        DraftInput,
        DraftRef,
        EventAck,
        JobFinished,
        JobInput,
        JobResult,
        JobState,
        JobStateView,
        MessageRecord,
        PermitAck,
        PermitRelease,
        PermitRequest,
        PublishInput,
        PublishResult,
        ReportInput,
        ReportRef,
        StepRecord,
        ToolInput,
        ToolResult,
        scheduler_workflow_id,
    )
    from .observability import bounded, log_workflow

# Bounded retry settings shared by every Activity policy: attempts are capped
# and delays grow exponentially up to RETRY_MAX_INTERVAL.
RETRY_INITIAL_INTERVAL = timedelta(seconds=1)
RETRY_BACKOFF_COEFFICIENT = 2.0
RETRY_MAX_INTERVAL = timedelta(seconds=15)

# Permanent application error types: retrying cannot succeed, so a failure with
# one of these types ends the step immediately. Activities also raise them with
# ``non_retryable=True``; the list is declared on every policy as well.
PERMANENT_ACTIVITY_ERRORS = [
    ACTIVITY_ERROR_INVALID_INPUT,
    ACTIVITY_ERROR_PERMISSION_DENIED,
    ACTIVITY_ERROR_CONFIGURATION,
]


def _retry_policy(*, maximum_attempts: int) -> RetryPolicy:
    if maximum_attempts < 1:
        raise ValueError("maximum_attempts must be >= 1; 0 would retry forever")
    return RetryPolicy(
        initial_interval=RETRY_INITIAL_INTERVAL,
        backoff_coefficient=RETRY_BACKOFF_COEFFICIENT,
        maximum_interval=RETRY_MAX_INTERVAL,
        maximum_attempts=maximum_attempts,
        non_retryable_error_types=list(PERMANENT_ACTIVITY_ERRORS),
    )


@dataclass(frozen=True)
class ActivityPolicy:
    """Timeouts and bounded retry policy for one Activity type.

    ``start_to_close_timeout`` bounds one attempt; ``schedule_to_close_timeout``
    bounds the whole Activity Execution including retries and retry backoff.
    Both are capped by the remaining job deadline when the Activity is
    scheduled (see :func:`bound_activity_timeouts`).
    """

    start_to_close_timeout: timedelta
    schedule_to_close_timeout: timedelta
    retry_policy: RetryPolicy


DECIDE_POLICY = ActivityPolicy(
    start_to_close_timeout=timedelta(seconds=120),
    schedule_to_close_timeout=timedelta(minutes=5),
    retry_policy=_retry_policy(maximum_attempts=3),
)
TOOL_POLICY = ActivityPolicy(
    start_to_close_timeout=timedelta(seconds=30),
    schedule_to_close_timeout=timedelta(minutes=2),
    retry_policy=_retry_policy(maximum_attempts=3),
)
STORAGE_POLICY = ActivityPolicy(
    start_to_close_timeout=timedelta(seconds=30),
    schedule_to_close_timeout=timedelta(minutes=2),
    retry_policy=_retry_policy(maximum_attempts=3),
)
PUBLISH_POLICY = ActivityPolicy(
    start_to_close_timeout=timedelta(seconds=30),
    schedule_to_close_timeout=timedelta(minutes=2),
    retry_policy=_retry_policy(maximum_attempts=5),
)

# Every Activity the Workflow can schedule has an explicit policy. The key is
# the Activity type name used in history; an unregistered Activity cannot be
# launched because ``activity_policy`` raises.
ACTIVITY_POLICIES: dict[str, ActivityPolicy] = {
    "decide_next_action": DECIDE_POLICY,
    "execute_tool": TOOL_POLICY,
    "save_draft": STORAGE_POLICY,
    "save_final_report": STORAGE_POLICY,
    "publish_report": PUBLISH_POLICY,
}

PREVIEW_CHARS = 500


class DeadlineExpired(Exception):
    """Internal signal: the job's absolute deadline has passed."""


class AdmissionRejected(Exception):
    """Internal signal: the scheduler rejected a permit request."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


class SchedulerUnavailable(Exception):
    """Internal signal: the scheduler Workflow could not be reached."""


def activity_type_name(activity_fn: Any) -> str:
    """Return the Activity type name Temporal records for ``activity_fn``."""
    definition = getattr(activity_fn, "__temporal_activity_definition", None)
    name = getattr(definition, "name", None)
    return name if isinstance(name, str) else str(activity_fn.__name__)


def activity_policy(activity_fn: Any) -> ActivityPolicy:
    """Return the explicit policy for ``activity_fn``.

    Raises ``LookupError`` when the Activity has no registered policy, so an
    Activity can never be launched without timeouts and bounded retries.
    """
    name = activity_type_name(activity_fn)
    policy = ACTIVITY_POLICIES.get(name)
    if policy is None:
        raise LookupError(f"No ActivityPolicy configured for Activity {name!r}")
    return policy


def bound_activity_timeouts(
    remaining: timedelta, policy: ActivityPolicy
) -> tuple[timedelta, timedelta]:
    """Cap both Activity timeouts by the remaining job deadline.

    ``schedule_to_close`` bounds the whole retry chain, so capping only
    ``start_to_close`` would let retries and retry backoff run past the job's
    absolute deadline.
    """
    if remaining <= timedelta(0):
        raise DeadlineExpired()
    return (
        min(policy.start_to_close_timeout, remaining),
        min(policy.schedule_to_close_timeout, remaining),
    )


def activity_failure_error(exc: ActivityError) -> str:
    """Compact, machine-readable terminal reason for a failed Activity.

    Preserves the Activity name, the error type and a bounded readable
    explanation, so a permanent failure and a retry-exhausted failure both end
    the job with a clear reason instead of a raw exception dump.
    """
    activity_name = exc.activity_type or "unknown_activity"
    cause = exc.cause
    if isinstance(cause, ActivityTimeoutError):
        timeout_type = cause.type.name if cause.type is not None else "UNKNOWN"
        return f"activity_timeout:{activity_name}:{timeout_type}"
    if isinstance(cause, ApplicationError):
        error_type = cause.type or type(cause).__name__
        return (
            f"activity_failed:{activity_name}:{error_type}: "
            f"{bounded(cause.message)}"
        )
    if cause is not None:
        return (
            f"activity_failed:{activity_name}:{type(cause).__name__}: "
            f"{bounded(str(cause))}"
        )
    return f"activity_failed:{activity_name}: {bounded(str(exc))}"


def publish_idempotency_key(job_id: str) -> str:
    """Stable idempotency key for a job's single logical publication.

    The Workflow builds the key once per logical publication and reuses the
    identical ``PublishInput`` for every retry of the same Activity Execution.
    """
    return f"{job_id}:publish:final"


def max_attempts_for_job(max_steps: int) -> dict[str, int]:
    """Upper bound on physical Activity attempts for one job.

    Each loop iteration runs at most one ``decide_next_action`` and one
    ``execute_tool``; approval, final save and publication run at most once per
    job. Each invocation is multiplied by its policy's ``maximum_attempts``.
    """
    return {
        "decide_next_action": max_steps * DECIDE_POLICY.retry_policy.maximum_attempts,
        "execute_tool": max_steps * TOOL_POLICY.retry_policy.maximum_attempts,
        "save_draft": STORAGE_POLICY.retry_policy.maximum_attempts,
        "save_final_report": STORAGE_POLICY.retry_policy.maximum_attempts,
        "publish_report": PUBLISH_POLICY.retry_policy.maximum_attempts,
    }


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def resolve_race_outcome(
    *,
    cancelled: bool = False,
    deadline_expired: bool = False,
    approval_rejected: bool = False,
    admission_rejected: bool = False,
    step_completed: bool = False,
) -> str | None:
    """Resolve simultaneous outcomes to one deterministic terminal status.

    This is the single place that encodes the documented race-resolution rule.
    The priority, highest first, is:

    1. ``CANCELLED`` — an external cancel request was delivered.
    2. ``TIMED_OUT`` — ``workflow.now() >= deadline_at``.
    3. ``FAILED`` — approval rejected, step limit, unknown action, Activity
       failure.
    4. ``SUCCEEDED`` — the final step completed and published.

    The inputs are observations made from replay-derived state and Temporal
    time, so the result is deterministic on replay and independent of wall
    clock reads or nondeterministic ordering.
    """
    if cancelled:
        return STATUS_CANCELLED
    if deadline_expired:
        return STATUS_TIMED_OUT
    if approval_rejected:
        return STATUS_FAILED
    if admission_rejected:
        return STATUS_FAILED
    if step_completed:
        return STATUS_SUCCEEDED
    return None


@workflow.defn
class AgentJobWorkflow:
    """One durable Workflow execution per agent job."""

    def __init__(self) -> None:
        self._state: JobState | None = None
        self._approval_result: str | None = None
        self._rejection_reason: str | None = None
        self._approval_granted = False
        self._pending_draft: str | None = None
        self._processed_event_ids: set[str] = set()
        self._permit_ack: PermitAck | None = None
        self._current_permit_id: str | None = None
        self._current_permit_step: int | None = None
        self._job_priority = 0
        self._scheduler_id: str | None = None
        self._job_finished_sent = False

    @workflow.run
    async def run(self, job: JobInput) -> JobResult:
        self._state = self._initialize(job)
        self._job_priority = job.priority
        self._scheduler_id = job.scheduler_id
        self._log(
            "job_started",
            step_number=0,
            max_steps=job.max_steps,
            require_approval=job.require_approval,
            deadline_at=self._state.deadline_at.isoformat(),
            status=self._state.status,
        )
        cancel_reason = workflow.cancellation_reason()
        start_outcome = resolve_race_outcome(
            cancelled=cancel_reason is not None,
            deadline_expired=self._deadline_expired(),
        )
        if start_outcome == STATUS_CANCELLED:
            self._record_cancelled(cancel_reason or "")
            await self._send_job_finished(STATUS_CANCELLED, ERROR_CANCELLED)
            raise asyncio.CancelledError()
        if start_outcome == STATUS_TIMED_OUT:
            return await self._finish_and_notify(
                STATUS_TIMED_OUT, error=ERROR_DEADLINE_EXPIRED
            )
        self._transition(STATUS_RUNNING, reason="started")

        try:
            while True:
                cancel_reason = workflow.cancellation_reason()
                loop_outcome = resolve_race_outcome(
                    cancelled=cancel_reason is not None,
                    deadline_expired=self._deadline_expired(),
                )
                if loop_outcome == STATUS_CANCELLED:
                    self._record_cancelled(cancel_reason or "")
                    await self._release_permit("cancelled")
                    await self._send_job_finished(STATUS_CANCELLED, ERROR_CANCELLED)
                    raise asyncio.CancelledError()
                if loop_outcome == STATUS_TIMED_OUT:
                    await self._release_permit("deadline_expired")
                    return await self._finish_and_notify(
                        STATUS_TIMED_OUT, error=ERROR_DEADLINE_EXPIRED
                    )
                if self._state.step_number >= job.max_steps:
                    await self._release_permit("terminal")
                    return await self._finish_and_notify(
                        STATUS_FAILED, error=ERROR_STEP_LIMIT
                    )

                step = self._state.step_number
                try:
                    await self._request_permit(job, step)
                except AdmissionRejected as exc:
                    outcome = resolve_race_outcome(
                        cancelled=workflow.cancellation_reason() is not None,
                        deadline_expired=self._deadline_expired(),
                        admission_rejected=True,
                    )
                    if outcome == STATUS_CANCELLED:
                        reason = workflow.cancellation_reason() or ""
                        self._record_cancelled(reason)
                        await self._send_job_finished(
                            STATUS_CANCELLED, ERROR_CANCELLED
                        )
                        raise asyncio.CancelledError() from None
                    if outcome == STATUS_TIMED_OUT:
                        return await self._finish_and_notify(
                            STATUS_TIMED_OUT, error=ERROR_DEADLINE_EXPIRED
                        )
                    return await self._finish_and_notify(
                        STATUS_FAILED,
                        error=f"{ERROR_ADMISSION_REJECTED}:{exc.reason}",
                    )
                except SchedulerUnavailable:
                    outcome = resolve_race_outcome(
                        cancelled=workflow.cancellation_reason() is not None,
                        deadline_expired=self._deadline_expired(),
                    )
                    if outcome == STATUS_CANCELLED:
                        reason = workflow.cancellation_reason() or ""
                        self._record_cancelled(reason)
                        await self._send_job_finished(
                            STATUS_CANCELLED, ERROR_CANCELLED
                        )
                        raise asyncio.CancelledError() from None
                    if outcome == STATUS_TIMED_OUT:
                        return await self._finish_and_notify(
                            STATUS_TIMED_OUT, error=ERROR_DEADLINE_EXPIRED
                        )
                    return await self._finish_and_notify(
                        STATUS_FAILED, error=ERROR_SCHEDULER_UNAVAILABLE
                    )
                result = await self._call_activity(
                    decide_next_action,
                    DecideInput(
                        job_id=job.job_id,
                        tenant_id=job.tenant_id,
                        question=job.question,
                        document_ids=list(job.document_ids),
                        messages=list(self._state.agent_state),
                        step_number=step,
                        max_steps=job.max_steps,
                        require_approval=job.require_approval,
                        approval_granted=self._approval_granted,
                        pending_draft=self._pending_draft,
                    ),
                    result_type=DecisionResult,
                    step_number=step,
                )
                # The decision's AI message is part of the step result; it is in
                # Workflow state before this step's tool/approval/complete work
                # and before the next logical step is launched.
                if result.ai_message is not None:
                    self._state.agent_state.append(result.ai_message)
                decision = result.decision
                self._log(
                    "step_decision",
                    step_number=step,
                    action=decision.action,
                    tool_name=decision.tool_name,
                    usage=result.usage,
                )

                if decision.action == ACTION_CALL_TOOL:
                    await self._handle_tool(job, decision, step)
                    await self._release_permit("step_completed")
                    self._state.step_number += 1
                    continue

                if decision.action == ACTION_REQUEST_APPROVAL:
                    outcome = await self._handle_approval(job, decision, step)
                    if outcome is not None:
                        return outcome
                    self._state.step_number += 1
                    continue

                if decision.action == ACTION_COMPLETE:
                    self._state.step_number += 1
                    return await self._handle_complete(
                        job, decision.report or "", step
                    )

                await self._release_permit("terminal")
                return await self._finish_and_notify(
                    STATUS_FAILED, error=f"unknown_action:{decision.action}"
                )
        except DeadlineExpired:
            await self._release_permit("deadline_expired")
            return await self._finish_and_notify(
                STATUS_TIMED_OUT, error=ERROR_DEADLINE_EXPIRED
            )
        except ActivityError as exc:
            # A cancelled in-flight Activity surfaces as an ActivityError whose
            # cause is CancelledError. Cancellation outranks failure, so record
            # the cancellation and preserve the CANCELED execution outcome.
            if is_cancelled_exception(exc):
                reason = workflow.cancellation_reason()
                if reason is not None:
                    await self._release_permit("cancelled")
                    if self._state.status != STATUS_CANCELLED:
                        self._record_cancelled(reason)
                    await self._send_job_finished(
                        STATUS_CANCELLED, ERROR_CANCELLED
                    )
                    raise asyncio.CancelledError()
            if self._deadline_expired():
                await self._release_permit("deadline_expired")
                return await self._finish_and_notify(
                    STATUS_TIMED_OUT, error=ERROR_DEADLINE_EXPIRED
                )
            await self._release_permit("activity_failed")
            return await self._finish_and_notify(
                STATUS_FAILED, error=activity_failure_error(exc)
            )
        except asyncio.CancelledError:
            reason = workflow.cancellation_reason()
            if reason is None:
                # Inner asyncio task cancellation, not a job cancel request:
                # preserve it without changing Workflow state.
                raise
            await self._release_permit("cancelled")
            if self._state.status != STATUS_CANCELLED:
                self._record_cancelled(reason)
            await self._send_job_finished(STATUS_CANCELLED, ERROR_CANCELLED)
            raise

    def _resolve_scheduler_id(self) -> str:
        if self._scheduler_id:
            return self._scheduler_id
        return scheduler_workflow_id(workflow.info().task_queue)

    @workflow.signal
    def permit_ack(self, ack: PermitAck) -> None:
        """Receive a scheduler permit acknowledgement for the current step."""
        state = self._state
        if (
            state is None
            or ack.job_id != state.job_id
            or ack.permit_id != self._current_permit_id
        ):
            state_step = state.step_number if state is not None else 0
            log_workflow(
                "permit_ack_ignored",
                job_id=state.job_id if state is not None else ack.job_id,
                tenant_id=state.tenant_id if state is not None else ack.tenant_id,
                step_number=state_step,
                permit_id=ack.permit_id,
                reason="stale_or_mismatched_permit",
                status=ack.state,
            )
            return
        self._permit_ack = ack

    async def _request_permit(self, job: JobInput, step: int) -> None:
        """Request the permit for one logical step and wait for the grant."""
        assert self._state is not None
        state = self._state
        permit_id = f"{job.job_id}:{step}"
        self._current_permit_id = permit_id
        self._current_permit_step = step
        self._permit_ack = None
        state.admission_state = ADMISSION_QUEUED
        state.permit_id = permit_id
        state.queue_position = None
        request = PermitRequest(
            permit_id=permit_id,
            job_id=job.job_id,
            tenant_id=job.tenant_id,
            step_number=step,
            priority=job.priority,
        )
        self._log(
            "slot_requested",
            step_number=step,
            permit_id=permit_id,
            priority=job.priority,
            admission_state=ADMISSION_QUEUED,
            reason="request",
        )
        handle = workflow.get_external_workflow_handle(self._resolve_scheduler_id())
        try:
            await handle.signal("request_permit", request)
        except Exception as exc:  # noqa: BLE001 - missing scheduler is explicit
            self._log(
                "scheduler_unavailable",
                step_number=step,
                permit_id=permit_id,
                reason=ERROR_SCHEDULER_UNAVAILABLE,
                error=bounded(str(exc)),
            )
            self._current_permit_id = None
            self._current_permit_step = None
            state.admission_state = ADMISSION_NONE
            state.permit_id = None
            raise SchedulerUnavailable(str(exc)) from None
        while True:
            if self._permit_ack is None:
                remaining = self._remaining()
                if remaining <= timedelta(0):
                    raise DeadlineExpired()
                try:
                    await workflow.wait_condition(
                        lambda: self._permit_ack is not None, timeout=remaining
                    )
                except TimeoutError:
                    raise DeadlineExpired() from None
            ack = self._permit_ack
            if ack is None:
                continue
            if ack.state == PERMIT_STATE_QUEUED:
                state.admission_state = ADMISSION_QUEUED
                state.queue_position = ack.queue_position
                self._permit_ack = None
                self._log(
                    "admission_deferred",
                    step_number=step,
                    permit_id=permit_id,
                    priority=job.priority,
                    admission_state=ADMISSION_QUEUED,
                    queue_position=ack.queue_position,
                    reason=ack.reason or "queued",
                )
                continue
            if ack.state == PERMIT_STATE_GRANTED:
                state.admission_state = ADMISSION_GRANTED
                state.queue_position = None
                self._log(
                    "slot_granted",
                    step_number=step,
                    permit_id=permit_id,
                    priority=job.priority,
                    admission_state=ADMISSION_GRANTED,
                    wait_seconds=ack.wait_seconds,
                    reason=ack.reason or "granted",
                )
                return
            # REJECTED: the scheduler did not enqueue or grant this request.
            state.admission_state = ADMISSION_REJECTED
            state.queue_position = None
            self._current_permit_id = None
            self._current_permit_step = None
            self._log(
                "admission_rejected",
                step_number=step,
                permit_id=permit_id,
                priority=job.priority,
                admission_state=ADMISSION_REJECTED,
                reason=ack.reason or "queue_full",
            )
            raise AdmissionRejected(ack.reason or "queue_full")

    async def _release_permit(self, reason: str) -> None:
        """Release the current step's permit exactly once (idempotent)."""
        permit_id = self._current_permit_id
        step = self._current_permit_step
        if permit_id is None or step is None:
            return
        # Clear locally before awaiting so a replayed/duplicate path cannot
        # send a second release for the same logical step.
        self._current_permit_id = None
        self._current_permit_step = None
        state = self._state
        if state is not None:
            state.admission_state = ADMISSION_NONE
            state.permit_id = None
            state.queue_position = None
        release = PermitRelease(
            permit_id=permit_id,
            job_id=state.job_id if state is not None else permit_id.split(":", 1)[0],
            tenant_id=state.tenant_id if state is not None else "",
            step_number=step,
            reason=reason,
        )
        handle = workflow.get_external_workflow_handle(self._resolve_scheduler_id())
        try:
            await handle.signal("release_permit", release)
        except Exception as exc:  # noqa: BLE001 - release failure is logged
            self._log(
                "slot_release_failed",
                step_number=step,
                permit_id=permit_id,
                reason=reason,
                error=bounded(str(exc)),
            )
            return
        self._log(
            "slot_released",
            step_number=step,
            permit_id=permit_id,
            priority=self._job_priority,
            reason=reason,
            admission_state=ADMISSION_NONE,
        )

    async def _send_job_finished(self, status: str, error: str | None) -> None:
        """Tell the scheduler the job is terminal (idempotent per job run)."""
        if self._job_finished_sent or self._state is None:
            return
        self._job_finished_sent = True
        finished = JobFinished(
            job_id=self._state.job_id,
            tenant_id=self._state.tenant_id,
            status=status,
            error=error,
            steps_completed=self._state.step_number,
        )
        handle = workflow.get_external_workflow_handle(self._resolve_scheduler_id())
        try:
            await handle.signal("job_finished", finished)
        except Exception as exc:  # noqa: BLE001 - signal failure is logged
            self._log(
                "job_finished_signal_failed",
                step_number=self._state.step_number,
                status=status,
                error=bounded(str(exc)),
            )

    async def _handle_tool(self, job: JobInput, decision: Decision, step: int) -> None:
        assert self._state is not None
        tool_result = await self._call_activity(
            execute_tool,
            ToolInput(
                job_id=job.job_id,
                tenant_id=job.tenant_id,
                document_ids=list(job.document_ids),
                step_number=step,
                tool_name=decision.tool_name or "",
                arguments=dict(decision.arguments),
            ),
            result_type=ToolResult,
            step_number=step,
        )
        self._state.agent_state.append(
            MessageRecord(
                role="tool",
                content=tool_result.content,
                tool_call_id=decision.tool_call_id,
                name=tool_result.tool_name,
            )
        )
        self._state.completed_steps.append(
            StepRecord(
                step_number=step,
                tool_name=tool_result.tool_name,
                arguments=dict(decision.arguments),
                result_preview=tool_result.content[:PREVIEW_CHARS],
                is_error=tool_result.is_error,
                action=ACTION_CALL_TOOL,
                result_chars=len(tool_result.content),
            )
        )
        self._log(
            "step_completed",
            step_number=step,
            action=ACTION_CALL_TOOL,
            tool_name=tool_result.tool_name,
            is_error=tool_result.is_error,
            result_chars=len(tool_result.content),
        )

    async def _handle_approval(
        self, job: JobInput, decision: Decision, step: int
    ) -> JobResult | None:
        assert self._state is not None
        if decision.tool_call_id:
            # The agent called the request_approval tool; close the tool call
            # so the conversation stays valid if it is ever replayed to the model.
            self._state.agent_state.append(
                MessageRecord(
                    role="tool",
                    content="Approval requested.",
                    tool_call_id=decision.tool_call_id,
                    name="request_approval",
                )
            )
        draft_id = decision.draft_id or f"{job.job_id}:draft:{step}"
        draft_text = decision.report or ""
        draft_ref = await self._call_activity(
            save_draft,
            DraftInput(
                job_id=job.job_id,
                tenant_id=job.tenant_id,
                draft_id=draft_id,
                content=draft_text,
                step_number=step,
            ),
            result_type=DraftRef,
            step_number=step,
        )
        self._state.draft_id = draft_id
        self._state.draft_uri = draft_ref.uri
        self._state.draft_text = draft_text
        self._state.approval_id = f"{job.job_id}:approval:{step}"
        self._state.approval_result = None
        # The draft step's result is durable in Workflow state before waiting.
        self._state.completed_steps.append(
            StepRecord(
                step_number=step,
                tool_name="request_approval",
                result_preview=draft_text[:PREVIEW_CHARS],
                action=ACTION_REQUEST_APPROVAL,
                result_chars=len(draft_text),
                result_ref=draft_ref.uri,
            )
        )
        # The draft step is done: release the execution slot before the job
        # waits for the external approval event. A job in WAITING_EVENT holds
        # no permit and another job can use the released slot.
        await self._release_permit("approval_wait")
        self._transition(
            STATUS_WAITING_EVENT,
            reason="approval_requested",
            approval_id=self._state.approval_id,
        )
        self._approval_result = None
        self._rejection_reason = None
        self._log(
            "approval_requested",
            step_number=step,
            draft_id=draft_id,
            draft_uri=draft_ref.uri,
            approval_id=self._state.approval_id,
        )

        remaining = self._remaining()
        if remaining <= timedelta(0):
            raise DeadlineExpired()
        self._log(
            "approval_waiting",
            step_number=step,
            timeout_seconds=round(remaining.total_seconds(), 3),
        )
        try:
            await workflow.wait_condition(
                lambda: self._approval_result is not None, timeout=remaining
            )
        except TimeoutError:
            raise DeadlineExpired() from None

        # The deadline wins over the approval decision: if the same Workflow
        # task resumed the wait at or after the deadline, do not apply the
        # approval/rejection. This keeps TIMED_OUT ahead of approval_rejected.
        outcome = resolve_race_outcome(
            deadline_expired=self._deadline_expired(),
            approval_rejected=self._approval_result == DECISION_REJECTED,
        )
        if outcome == STATUS_TIMED_OUT:
            raise DeadlineExpired()

        self._state.approval_result = self._approval_result
        self._log(
            "approval_resolved",
            step_number=step,
            decision=self._approval_result,
        )
        if outcome == STATUS_FAILED:
            self._state.rejection_reason = self._rejection_reason
            await self._release_permit("terminal")
            return await self._finish_and_notify(
                STATUS_FAILED, error=ERROR_APPROVAL_REJECTED
            )

        self._transition(
            STATUS_RUNNING,
            reason="approval_accepted",
            approval_id=self._state.approval_id,
        )
        self._approval_granted = True
        self._pending_draft = draft_text
        return None

    async def _handle_complete(
        self, job: JobInput, report: str, step: int
    ) -> JobResult:
        assert self._state is not None
        report_ref = await self._call_activity(
            save_final_report,
            ReportInput(
                job_id=job.job_id,
                tenant_id=job.tenant_id,
                report=report,
                step_number=step,
            ),
            result_type=ReportRef,
            step_number=step,
        )
        publication = await self._call_activity(
            publish_report,
            PublishInput(
                job_id=job.job_id,
                tenant_id=job.tenant_id,
                report_uri=report_ref.uri,
                idempotency_key=publish_idempotency_key(job.job_id),
                step_number=step,
            ),
            result_type=PublishResult,
            step_number=step,
        )
        self._state.report = report
        self._state.report_uri = report_ref.uri
        self._state.publication = publication
        self._state.completed_steps.append(
            StepRecord(
                step_number=step,
                result_preview=report[:PREVIEW_CHARS],
                action=ACTION_COMPLETE,
                result_chars=len(report),
                result_ref=report_ref.uri,
            )
        )
        self._log(
            "publication_registered",
            step_number=step,
            report_uri=report_ref.uri,
            publication_id=publication.publication_id,
            idempotency_key=publication.idempotency_key,
            duplicate=publication.duplicate,
        )
        outcome = resolve_race_outcome(
            cancelled=workflow.cancellation_reason() is not None,
            deadline_expired=self._deadline_expired(),
            step_completed=True,
        )
        await self._release_permit("terminal")
        if outcome == STATUS_CANCELLED:
            raise asyncio.CancelledError()
        if outcome == STATUS_TIMED_OUT:
            raise DeadlineExpired()
        return await self._finish_and_notify(STATUS_SUCCEEDED)

    @workflow.update
    def submit_event(self, event: ApprovalEvent) -> EventAck:
        """Validate and apply an external approval/rejection event."""
        state = self._state
        if state is None:
            ack = EventAck(
                accepted=False, reason="not_initialized", status=STATUS_QUEUED
            )
        elif event.event_id in self._processed_event_ids:
            ack = EventAck(
                accepted=False, reason="duplicate_event", status=state.status
            )
        elif event.job_id != state.job_id:
            ack = EventAck(
                accepted=False, reason="job_id_mismatch", status=state.status
            )
        elif state.status in TERMINAL_STATUSES:
            ack = EventAck(accepted=False, reason="job_terminal", status=state.status)
        elif self._deadline_expired():
            ack = EventAck(
                accepted=False, reason="deadline_expired", status=state.status
            )
        elif state.status != STATUS_WAITING_EVENT:
            ack = EventAck(
                accepted=False, reason="not_waiting_for_approval", status=state.status
            )
        elif event.event_type != EVENT_APPROVAL_RESPONSE:
            ack = EventAck(
                accepted=False, reason="unsupported_event_type", status=state.status
            )
        elif event.approval_id != state.approval_id:
            ack = EventAck(
                accepted=False, reason="approval_id_mismatch", status=state.status
            )
        elif event.decision not in (DECISION_APPROVED, DECISION_REJECTED):
            ack = EventAck(
                accepted=False, reason="invalid_decision", status=state.status
            )
        else:
            self._processed_event_ids.add(event.event_id)
            state.processed_event_ids.append(event.event_id)
            self._approval_result = event.decision
            self._rejection_reason = event.reason
            ack = EventAck(accepted=True, reason="accepted", status=state.status)

        self._log_event(event, ack=ack)
        return ack

    @workflow.query
    def get_state(self) -> JobStateView:
        """Return a snapshot of the job's durable state."""
        state = self._state
        if state is None:
            raise RuntimeError("workflow state is not initialized")
        return JobStateView(
            job_id=state.job_id,
            tenant_id=state.tenant_id,
            status=state.status,
            step_number=state.step_number,
            completed_steps=list(state.completed_steps),
            deadline_at=state.deadline_at,
            approval_id=state.approval_id,
            approval_result=state.approval_result,
            draft_id=state.draft_id,
            draft_uri=state.draft_uri,
            rejection_reason=state.rejection_reason,
            report_uri=state.report_uri,
            publication=state.publication,
            error=state.error,
            cancel_reason=state.cancel_reason,
            admission_state=state.admission_state,
            permit_id=state.permit_id,
            queue_position=state.queue_position,
        )

    def _initialize(self, job: JobInput) -> JobState:
        return JobState(
            job_id=job.job_id,
            tenant_id=job.tenant_id,
            status=STATUS_QUEUED,
            step_number=0,
            agent_state=[MessageRecord(role="human", content=job.question)],
            completed_steps=[],
            deadline_at=_as_utc(job.deadline_at),
        )

    def _remaining(self) -> timedelta:
        assert self._state is not None
        return self._state.deadline_at - workflow.now()

    def _deadline_expired(self) -> bool:
        return self._remaining() <= timedelta(0)

    def _log(self, event: str, *, step_number: int, **fields: Any) -> None:
        assert self._state is not None
        log_workflow(
            event,
            job_id=self._state.job_id,
            tenant_id=self._state.tenant_id,
            step_number=step_number,
            **fields,
        )

    def _log_event(self, event: ApprovalEvent, *, ack: EventAck) -> None:
        state = self._state
        job_id = state.job_id if state is not None else event.job_id
        tenant_id = state.tenant_id if state is not None else ""
        step_number = state.step_number if state is not None else 0
        log_workflow(
            "event_received",
            job_id=job_id,
            tenant_id=tenant_id,
            step_number=step_number,
            event_id=event.event_id,
            event_type=event.event_type,
            approval_id=event.approval_id,
            accepted=ack.accepted,
            reason=ack.reason,
            status=ack.status,
        )
        log_workflow(
            "approval_event",
            job_id=job_id,
            tenant_id=tenant_id,
            step_number=step_number,
            event_id=event.event_id,
            event_type=event.event_type,
            approval_id=event.approval_id,
            decision=event.decision,
            accepted=ack.accepted,
            reason=ack.reason,
            status=ack.status,
        )

    def _transition(
        self,
        new_status: str,
        *,
        reason: str | None = None,
        **fields: Any,
    ) -> None:
        """Apply one validated state transition and log it.

        Terminal statuses are immutable and only transitions listed in
        ``ALLOWED_TRANSITIONS`` are accepted. ``_finish`` is the only caller
        that writes a terminal status.
        """
        assert self._state is not None
        current = self._state.status
        if current in TERMINAL_STATUSES:
            raise RuntimeError(
                f"cannot transition from terminal status {current} to {new_status}"
            )
        allowed = ALLOWED_TRANSITIONS.get(current, frozenset())
        if new_status not in allowed:
            raise RuntimeError(f"invalid state transition {current} -> {new_status}")
        self._state.status = new_status
        self._log(
            "state_transition",
            step_number=self._state.step_number,
            from_status=current,
            to_status=new_status,
            status=new_status,
            reason=reason,
            **fields,
        )

    def _log_finished(
        self, status: str, *, error: str | None, **fields: Any
    ) -> None:
        assert self._state is not None
        self._log(
            "job_finished",
            step_number=self._state.step_number,
            status=status,
            steps_completed=self._state.step_number,
            error=error,
            **fields,
        )

    def _record_cancelled(self, reason: str) -> None:
        """Record a job cancellation without returning a ``JobResult``.

        The caller re-raises ``asyncio.CancelledError`` so the SDK closes the
        execution as ``CANCELED`` instead of ``COMPLETED``.
        """
        assert self._state is not None
        if self._state.status in TERMINAL_STATUSES:
            # A cancellation request never changes an already-terminal state;
            # repeated cancellation observations are idempotent.
            return
        bounded_reason = bounded(reason)
        self._log(
            "cancellation_observed",
            step_number=self._state.step_number,
            status=self._state.status,
            reason=ERROR_CANCELLED,
            cancel_reason=bounded_reason,
            approval_id=self._state.approval_id,
        )
        self._state.cancel_reason = bounded_reason
        self._transition(
            STATUS_CANCELLED,
            reason=ERROR_CANCELLED,
            cancel_reason=bounded_reason,
        )
        self._state.error = ERROR_CANCELLED
        self._log_finished(
            STATUS_CANCELLED,
            error=ERROR_CANCELLED,
            cancel_reason=bounded_reason,
        )

    async def _call_activity(
        self,
        activity_fn: Any,
        arg: Any,
        *,
        result_type: Any,
        step_number: int,
    ) -> Any:
        """Run one Activity under its explicit policy and the job deadline.

        Both timeouts are capped by the remaining job deadline, so an Activity
        retry sequence cannot continue past ``deadline_at``.
        """
        assert self._state is not None
        policy = activity_policy(activity_fn)
        activity_name = activity_type_name(activity_fn)
        start_to_close, schedule_to_close = bound_activity_timeouts(
            self._remaining(), policy
        )
        self._log(
            "activity_scheduled",
            step_number=step_number,
            activity=activity_name,
            start_to_close_seconds=round(start_to_close.total_seconds(), 3),
            schedule_to_close_seconds=round(schedule_to_close.total_seconds(), 3),
            maximum_attempts=policy.retry_policy.maximum_attempts,
        )
        scheduled_at = workflow.now()
        try:
            result = await workflow.execute_activity(
                activity_fn,
                arg,
                result_type=result_type,
                start_to_close_timeout=start_to_close,
                schedule_to_close_timeout=schedule_to_close,
                retry_policy=policy.retry_policy,
            )
        except ActivityError as exc:
            self._log(
                "activity_failed",
                step_number=step_number,
                activity=activity_name,
                error=activity_failure_error(exc),
                retry_state=(
                    exc.retry_state.name if exc.retry_state is not None else None
                ),
            )
            raise
        self._log(
            "activity_completed",
            step_number=step_number,
            activity=activity_name,
            elapsed_seconds=round(
                (workflow.now() - scheduled_at).total_seconds(), 3
            ),
        )
        return result

    async def _finish_and_notify(
        self, status: str, *, error: str | None = None
    ) -> JobResult:
        """Finish the job and tell the scheduler it is terminal."""
        result = self._finish(status, error=error)
        await self._send_job_finished(status, error)
        return result

    def _finish(self, status: str, *, error: str | None = None) -> JobResult:
        assert self._state is not None
        if status == STATUS_TIMED_OUT and error == ERROR_DEADLINE_EXPIRED:
            self._log(
                "deadline_expired",
                step_number=self._state.step_number,
                status=self._state.status,
                reason=error,
                approval_id=self._state.approval_id,
            )
        self._transition(status, reason=error)
        self._state.error = error
        self._log_finished(status, error=error)
        return JobResult(
            job_id=self._state.job_id,
            status=status,
            steps_completed=self._state.step_number,
            report=self._state.report,
            report_uri=self._state.report_uri,
            publication=self._state.publication,
            error=error,
            draft_id=self._state.draft_id,
            draft_uri=self._state.draft_uri,
            rejection_reason=self._state.rejection_reason,
            admission_state=self._state.admission_state,
            permit_id=self._state.permit_id,
            queue_position=self._state.queue_position,
        )
