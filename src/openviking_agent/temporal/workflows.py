"""The durable agent-job Workflow.

The Workflow owns the job lifecycle: it initializes state, enforces the
deadline and step limit, calls the decision Activity, executes tools through
Activities, waits for approval, saves and publishes the report, and sets a
terminal status. It never performs LLM or document operations itself.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, TemporalError

with workflow.unsafe.imports_passed_through():
    from .activities import (
        decide_next_action,
        execute_tool,
        publish_report,
        save_draft,
        save_final_report,
    )
    from .logging import log_workflow_event
    from .models import (
        ACTION_CALL_TOOL,
        ACTION_COMPLETE,
        ACTION_REQUEST_APPROVAL,
        DECISION_APPROVED,
        DECISION_REJECTED,
        ERROR_APPROVAL_REJECTED,
        ERROR_DEADLINE_EXPIRED,
        ERROR_STEP_LIMIT,
        EVENT_APPROVAL_RESPONSE,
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
        JobInput,
        JobResult,
        JobState,
        JobStateView,
        MessageRecord,
        PublishInput,
        PublishResult,
        ReportInput,
        ReportRef,
        StepRecord,
        ToolInput,
        ToolResult,
    )

# Per-Activity timeouts and retry policies.
DECIDE_TIMEOUT = timedelta(seconds=120)
DECIDE_SCHEDULE_TIMEOUT = timedelta(minutes=5)
DECIDE_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=15),
    maximum_attempts=3,
    non_retryable_error_types=[
        "InvalidInput",
        "PermissionDenied",
        "ConfigurationError",
    ],
)

TOOL_TIMEOUT = timedelta(seconds=30)
TOOL_SCHEDULE_TIMEOUT = timedelta(minutes=2)
TOOL_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=15),
    maximum_attempts=3,
    non_retryable_error_types=["InvalidInput", "PermissionDenied"],
)

STORAGE_TIMEOUT = timedelta(seconds=30)
STORAGE_SCHEDULE_TIMEOUT = timedelta(minutes=2)
STORAGE_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=15),
    maximum_attempts=3,
)

PUBLISH_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=15),
    maximum_attempts=5,
)

PREVIEW_CHARS = 500


class _DeadlineExpired(Exception):
    """Internal signal: the job's absolute deadline has passed."""


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _timeout_override(seconds: float | None, default: timedelta) -> timedelta:
    """Return a deterministic timeout override, or the production default."""
    if seconds is None:
        return default
    return timedelta(seconds=seconds)


def _workflow_info_or_none():
    try:
        return workflow.info()
    except TemporalError:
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

    def _log(
        self,
        level: int,
        event: str,
        *,
        message: str | None = None,
        job_id: str | None = None,
        tenant_id: str | None = None,
        **fields: Any,
    ) -> None:
        info = _workflow_info_or_none()
        state = self._state
        log_workflow_event(
            level,
            event,
            message=message,
            job_id=job_id if job_id is not None else (state.job_id if state else None),
            tenant_id=tenant_id
            if tenant_id is not None
            else (state.tenant_id if state else None),
            workflow_id=info.workflow_id if info else None,
            workflow_run_id=info.run_id if info else None,
            workflow_type=info.workflow_type if info else None,
            **fields,
        )

    def _log_event_ack(
        self,
        event: ApprovalEvent,
        ack: EventAck,
        *,
        level: int,
        outcome: str,
        details: dict[str, Any] | None = None,
    ) -> None:
        state = self._state
        self._log(
            level,
            "approval_event",
            outcome=outcome,
            job_id=event.job_id,
            tenant_id=state.tenant_id if state else None,
            step_number=state.step_number if state else None,
            event_id=event.event_id,
            event_type=event.event_type,
            approval_id=event.approval_id,
            decision=event.decision,
            accepted=ack.accepted,
            reason=ack.reason,
            status=ack.status,
            details=details or {},
        )

    @workflow.run
    async def run(self, job: JobInput) -> JobResult:
        self._state = self._initialize(job)
        self._log(
            logging.INFO,
            "workflow_started",
            outcome="started",
            step_number=0,
            details={
                "deadline_at": _as_utc(job.deadline_at).isoformat(),
                "max_steps": job.max_steps,
                "require_approval": job.require_approval,
                "priority": job.priority,
                "document_count": len(job.document_ids),
                "question_length": len(job.question),
            },
        )
        if self._deadline_expired():
            return self._finish(STATUS_TIMED_OUT, error=ERROR_DEADLINE_EXPIRED)
        self._state.status = STATUS_RUNNING

        try:
            while True:
                if self._deadline_expired():
                    return self._finish(STATUS_TIMED_OUT, error=ERROR_DEADLINE_EXPIRED)
                if self._state.step_number >= job.max_steps:
                    return self._finish(STATUS_FAILED, error=ERROR_STEP_LIMIT)

                self._log(
                    logging.INFO,
                    "decision_started",
                    outcome="started",
                    step_number=self._state.step_number,
                    details={"max_steps": job.max_steps},
                )
                result = await self._call_activity(
                    decide_next_action,
                    DecideInput(
                        job_id=job.job_id,
                        tenant_id=job.tenant_id,
                        question=job.question,
                        document_ids=list(job.document_ids),
                        messages=list(self._state.agent_state),
                        step_number=self._state.step_number,
                        max_steps=job.max_steps,
                        require_approval=job.require_approval,
                        approval_granted=self._approval_granted,
                        pending_draft=self._pending_draft,
                    ),
                    result_type=DecisionResult,
                    start_to_close=_timeout_override(
                        job.decide_timeout_seconds, DECIDE_TIMEOUT
                    ),
                    schedule_to_close=DECIDE_SCHEDULE_TIMEOUT,
                    retry_policy=DECIDE_RETRY,
                )
                if result.ai_message is not None:
                    self._state.agent_state.append(result.ai_message)
                decision = result.decision
                self._log(
                    logging.INFO,
                    "decision_action",
                    outcome="succeeded",
                    step_number=self._state.step_number,
                    decision=decision.action,
                    details={
                        "tool_name": decision.tool_name,
                        "has_report": decision.report is not None,
                        "report_length": len(decision.report or ""),
                    },
                )

                if decision.action == ACTION_CALL_TOOL:
                    await self._handle_tool(job, decision)
                    self._state.step_number += 1
                    continue

                if decision.action == ACTION_REQUEST_APPROVAL:
                    outcome = await self._handle_approval(job, decision)
                    if outcome is not None:
                        return outcome
                    self._state.step_number += 1
                    continue

                if decision.action == ACTION_COMPLETE:
                    self._state.step_number += 1
                    return await self._handle_complete(job, decision.report or "")

                return self._finish(
                    STATUS_FAILED, error=f"unknown_action:{decision.action}"
                )
        except _DeadlineExpired:
            return self._finish(STATUS_TIMED_OUT, error=ERROR_DEADLINE_EXPIRED)
        except ActivityError as exc:
            if self._deadline_expired():
                return self._finish(STATUS_TIMED_OUT, error=ERROR_DEADLINE_EXPIRED)
            detail = str(exc)
            cause = getattr(exc, "cause", None)
            if cause is not None:
                detail = f"{detail}: {cause}"
            return self._finish(STATUS_FAILED, error=f"activity_failed:{detail}")

    async def _handle_tool(self, job: JobInput, decision: Decision) -> None:
        assert self._state is not None
        step_number = self._state.step_number
        tool_name = decision.tool_name or ""
        self._log(
            logging.INFO,
            "tool_step_started",
            outcome="started",
            step_number=step_number,
            tool_name=tool_name,
            details={"arguments": dict(decision.arguments)},
        )
        tool_result = await self._call_activity(
            execute_tool,
            ToolInput(
                job_id=job.job_id,
                tenant_id=job.tenant_id,
                document_ids=list(job.document_ids),
                step_number=step_number,
                tool_name=tool_name,
                arguments=dict(decision.arguments),
            ),
            result_type=ToolResult,
            start_to_close=_timeout_override(job.tool_timeout_seconds, TOOL_TIMEOUT),
            schedule_to_close=TOOL_SCHEDULE_TIMEOUT,
            retry_policy=TOOL_RETRY,
        )
        self._log(
            logging.INFO if not tool_result.is_error else logging.WARNING,
            "tool_step_finished",
            outcome="failed" if tool_result.is_error else "succeeded",
            step_number=step_number,
            tool_name=tool_result.tool_name,
            details={
                "result_preview": tool_result.content[:PREVIEW_CHARS],
                "result_length": len(tool_result.content),
                "is_error": tool_result.is_error,
            },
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
                step_number=self._state.step_number,
                tool_name=tool_result.tool_name,
                arguments=dict(decision.arguments),
                result_preview=tool_result.content[:PREVIEW_CHARS],
                is_error=tool_result.is_error,
            )
        )

    async def _handle_approval(
        self, job: JobInput, decision: Decision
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
        draft_id = decision.draft_id or f"{job.job_id}:draft:{self._state.step_number}"
        draft_text = decision.report or ""
        draft_ref = await self._call_activity(
            save_draft,
            DraftInput(
                job_id=job.job_id,
                tenant_id=job.tenant_id,
                draft_id=draft_id,
                content=draft_text,
            ),
            result_type=DraftRef,
            start_to_close=_timeout_override(
                job.storage_timeout_seconds, STORAGE_TIMEOUT
            ),
            schedule_to_close=STORAGE_SCHEDULE_TIMEOUT,
            retry_policy=STORAGE_RETRY,
        )
        self._state.draft_id = draft_id
        self._state.draft_uri = draft_ref.uri
        self._state.draft_text = draft_text
        step_number = self._state.step_number
        self._state.approval_id = f"{job.job_id}:approval:{step_number}"
        self._state.approval_result = None
        self._state.status = STATUS_WAITING_EVENT
        self._approval_result = None
        self._rejection_reason = None
        self._log(
            logging.INFO,
            "approval_wait_started",
            outcome="started",
            step_number=step_number,
            approval_id=self._state.approval_id,
            details={
                "draft_id": draft_id,
                "draft_uri": draft_ref.uri,
                "draft_length": len(draft_text),
                "deadline_at": self._state.deadline_at.isoformat(),
            },
        )

        remaining = self._remaining()
        if remaining <= timedelta(0):
            self._log(
                logging.WARNING,
                "approval_timeout",
                outcome="timed_out",
                step_number=step_number,
                approval_id=self._state.approval_id,
                details={"reason": "deadline_already_expired"},
            )
            raise _DeadlineExpired()
        try:
            await workflow.wait_condition(
                lambda: self._approval_result is not None, timeout=remaining
            )
        except TimeoutError:
            self._log(
                logging.WARNING,
                "approval_timeout",
                outcome="timed_out",
                step_number=step_number,
                approval_id=self._state.approval_id,
                details={"reason": "wait_condition_timeout"},
            )
            raise _DeadlineExpired() from None

        self._state.approval_result = self._approval_result
        self._log(
            logging.INFO
            if self._approval_result == DECISION_APPROVED
            else logging.WARNING,
            "approval_resolved",
            outcome="accepted"
            if self._approval_result == DECISION_APPROVED
            else "rejected",
            step_number=step_number,
            approval_id=self._state.approval_id,
            decision=self._approval_result,
            details={"rejection_reason": self._rejection_reason},
        )
        if self._approval_result == DECISION_REJECTED:
            self._state.rejection_reason = self._rejection_reason
            return self._finish(STATUS_FAILED, error=ERROR_APPROVAL_REJECTED)

        self._state.status = STATUS_RUNNING
        self._approval_granted = True
        self._pending_draft = draft_text
        return None

    async def _handle_complete(self, job: JobInput, report: str) -> JobResult:
        assert self._state is not None
        step_number = self._state.step_number
        self._log(
            logging.INFO,
            "final_report_save_started",
            outcome="started",
            step_number=step_number,
            details={"report_length": len(report)},
        )
        report_ref = await self._call_activity(
            save_final_report,
            ReportInput(
                job_id=job.job_id,
                tenant_id=job.tenant_id,
                report=report,
                step_number=step_number,
            ),
            result_type=ReportRef,
            start_to_close=_timeout_override(
                job.storage_timeout_seconds, STORAGE_TIMEOUT
            ),
            schedule_to_close=STORAGE_SCHEDULE_TIMEOUT,
            retry_policy=STORAGE_RETRY,
        )
        self._log(
            logging.INFO,
            "final_report_saved",
            outcome="succeeded",
            step_number=step_number,
            details={
                "report_uri": report_ref.uri,
                "report_length": len(report),
            },
        )
        idempotency_key = f"{job.job_id}:publish:final"
        self._log(
            logging.INFO,
            "publish_started",
            outcome="started",
            step_number=step_number,
            details={
                "idempotency_key": idempotency_key,
                "report_uri": report_ref.uri,
            },
        )
        publication = await self._call_activity(
            publish_report,
            PublishInput(
                job_id=job.job_id,
                tenant_id=job.tenant_id,
                report_uri=report_ref.uri,
                idempotency_key=idempotency_key,
            ),
            result_type=PublishResult,
            start_to_close=_timeout_override(
                job.storage_timeout_seconds, STORAGE_TIMEOUT
            ),
            schedule_to_close=STORAGE_SCHEDULE_TIMEOUT,
            retry_policy=PUBLISH_RETRY,
        )
        self._log(
            logging.INFO,
            "report_published",
            outcome="duplicate" if publication.duplicate else "succeeded",
            step_number=step_number,
            publication_id=publication.publication_id,
            duplicate=publication.duplicate,
            details={
                "idempotency_key": publication.idempotency_key,
                "uri": publication.uri,
            },
        )
        self._state.report = report
        self._state.report_uri = report_ref.uri
        self._state.publication = publication
        return self._finish(STATUS_SUCCEEDED)

    @workflow.update
    def submit_event(self, event: ApprovalEvent) -> EventAck:
        """Validate and apply an external approval/rejection event."""
        state = self._state
        if state is None:
            ack = EventAck(
                accepted=False, reason="not_initialized", status=STATUS_QUEUED
            )
            self._log_event_ack(event, ack, level=logging.WARNING, outcome="rejected")
            return ack
        if event.event_id in self._processed_event_ids:
            ack = EventAck(
                accepted=False, reason="duplicate_event", status=state.status
            )
            self._log_event_ack(event, ack, level=logging.WARNING, outcome="duplicate")
            return ack
        if event.job_id != state.job_id:
            ack = EventAck(
                accepted=False, reason="job_id_mismatch", status=state.status
            )
            self._log_event_ack(
                event,
                ack,
                level=logging.WARNING,
                outcome="rejected",
                details={"expected_job_id": state.job_id},
            )
            return ack
        if state.status in TERMINAL_STATUSES:
            ack = EventAck(accepted=False, reason="job_terminal", status=state.status)
            self._log_event_ack(event, ack, level=logging.WARNING, outcome="rejected")
            return ack
        if state.status != STATUS_WAITING_EVENT:
            ack = EventAck(
                accepted=False, reason="not_waiting_for_approval", status=state.status
            )
            self._log_event_ack(event, ack, level=logging.WARNING, outcome="rejected")
            return ack
        if event.event_type != EVENT_APPROVAL_RESPONSE:
            ack = EventAck(
                accepted=False, reason="unsupported_event_type", status=state.status
            )
            self._log_event_ack(event, ack, level=logging.WARNING, outcome="rejected")
            return ack
        if event.approval_id != state.approval_id:
            ack = EventAck(
                accepted=False, reason="approval_id_mismatch", status=state.status
            )
            self._log_event_ack(
                event,
                ack,
                level=logging.WARNING,
                outcome="rejected",
                details={"expected_approval_id": state.approval_id},
            )
            return ack
        if event.decision not in (DECISION_APPROVED, DECISION_REJECTED):
            ack = EventAck(
                accepted=False, reason="invalid_decision", status=state.status
            )
            self._log_event_ack(event, ack, level=logging.WARNING, outcome="rejected")
            return ack

        self._processed_event_ids.add(event.event_id)
        state.processed_event_ids.append(event.event_id)
        self._approval_result = event.decision
        self._rejection_reason = event.reason
        ack = EventAck(accepted=True, reason="accepted", status=state.status)
        self._log_event_ack(event, ack, level=logging.INFO, outcome="accepted")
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

    async def _call_activity(
        self,
        activity_fn,
        arg,
        *,
        result_type,
        start_to_close: timedelta,
        schedule_to_close: timedelta,
        retry_policy: RetryPolicy,
    ):
        remaining = self._remaining()
        if remaining <= timedelta(0):
            raise _DeadlineExpired()
        return await workflow.execute_activity(
            activity_fn,
            arg,
            result_type=result_type,
            start_to_close_timeout=min(start_to_close, remaining),
            schedule_to_close_timeout=schedule_to_close,
            retry_policy=retry_policy,
        )

    def _finish(self, status: str, *, error: str | None = None) -> JobResult:
        assert self._state is not None
        self._state.status = status
        self._state.error = error
        level = logging.INFO
        if status == STATUS_FAILED:
            level = logging.ERROR
        elif status == STATUS_TIMED_OUT:
            level = logging.WARNING
        publication = self._state.publication
        self._log(
            level,
            "workflow_finished",
            outcome=status.lower(),
            status=status,
            error=error,
            step_number=self._state.step_number,
            publication_id=publication.publication_id if publication else None,
            duplicate=publication.duplicate if publication else None,
            details={
                "steps_completed": self._state.step_number,
                "report_uri": self._state.report_uri,
                "draft_id": self._state.draft_id,
                "rejection_reason": self._state.rejection_reason,
            },
        )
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
        )
