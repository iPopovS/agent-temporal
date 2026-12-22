"""CLI for creating and inspecting durable agent jobs on Temporal.

Operations::

    python -m openviking_agent.temporal.starter create "Who is ...?" --tenant tenant-a --idempotency-key req-123
    python -m openviking_agent.temporal.starter status <job_id>
    python -m openviking_agent.temporal.starter run "Who is ...?" --tenant tenant-a
    python -m openviking_agent.temporal.starter event <job_id> --event-type APPROVAL_RESPONSE --approval-id <id> --decision APPROVED
    python -m openviking_agent.temporal.starter cancel <job_id> --reason "no longer needed"

The legacy positional invocation without a subcommand behaves like ``run``.
Job ids are deterministic from ``--tenant`` and ``--idempotency-key`` and are
also the Temporal Workflow ID, so repeated create requests map to one logical
job and one Workflow execution (including after the Workflow has closed).
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from temporalio.api.enums.v1 import WorkflowExecutionStatus
from temporalio.client import (
    Client,
    WorkflowFailureError,
    WorkflowUpdateFailedError,
)
from temporalio.service import RPCError

from .job_creation import (
    IdempotencyConflictError,
    JobCreation,
    create_job,
    job_id_for,
    request_fingerprint,
)
from .models import (
    ERROR_CANCELLED,
    EVENT_APPROVAL_RESPONSE,
    POLICY_FAIR,
    SCHEDULER_POLICIES,
    STATUS_CANCELLED,
    STATUS_FAILED,
    STATUS_TIMED_OUT,
    TASK_QUEUE,
    ApprovalEvent,
    JobInput,
    JobResult,
    JobStateView,
    PublishResult,
    SchedulerConfig,
)
from .scheduler import ensure_scheduler
from .workflows import AgentJobWorkflow

DEFAULT_TENANT = "tenant-demo"
DEFAULT_DEADLINE_SECONDS = 600
DEFAULT_PRIORITY = 0
DEFAULT_MAX_STEPS = 16

_OPERATIONS = ("create", "status", "run", "event", "cancel")
_HELP_FLAGS = {"-h", "--help"}


def _add_job_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("question", nargs="+", help="Question for the agent.")
    parser.add_argument(
        "--tenant",
        default=DEFAULT_TENANT,
        help=f"Tenant id (default: {DEFAULT_TENANT}).",
    )
    parser.add_argument(
        "--idempotency-key",
        default=None,
        help=(
            "Caller-supplied stable key scoped by --tenant. Repeated create "
            "requests with the same tenant and key resolve to the same job "
            "and do not start a second Workflow. If omitted, a random key is "
            "generated, so calls are not deduplicated across retries."
        ),
    )
    parser.add_argument(
        "--deadline-seconds",
        type=int,
        default=DEFAULT_DEADLINE_SECONDS,
        help=f"Job deadline in seconds (default: {DEFAULT_DEADLINE_SECONDS}).",
    )
    parser.add_argument(
        "--priority",
        type=int,
        default=DEFAULT_PRIORITY,
        help=f"Job priority (default: {DEFAULT_PRIORITY}).",
    )
    parser.add_argument(
        "--require-approval",
        action="store_true",
        help="Require human approval before publishing the final report.",
    )
    parser.add_argument(
        "--max-steps",
        type=int,
        default=DEFAULT_MAX_STEPS,
        help=f"Maximum agent steps (default: {DEFAULT_MAX_STEPS}).",
    )
    parser.add_argument(
        "--document-id",
        action="append",
        default=[],
        help="Document id in scope (repeatable; default: no restriction).",
    )
    parser.add_argument(
        "--job-id",
        default=None,
        help=(
            "Optional; must match the deterministic job id derived from "
            "--tenant and --idempotency-key."
        ),
    )
    parser.add_argument(
        "--policy",
        choices=sorted(SCHEDULER_POLICIES),
        default=POLICY_FAIR,
        help=f"Scheduler policy stored in SchedulerConfig (default: {POLICY_FAIR}).",
    )
    parser.add_argument(
        "--scheduler-id",
        default=None,
        help=(
            "Scheduler Workflow id (default: deterministic from the task "
            "queue). The scheduler is started/reused before the job."
        ),
    )


def _add_event_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "job_id",
        nargs="?",
        help="Target job id (the Temporal Workflow id).",
    )
    parser.add_argument(
        "--job-id",
        dest="event_job_id",
        default=None,
        help=(
            "Target job id; accepted as an alternative to the positional "
            "job_id. If both are supplied they must match."
        ),
    )
    parser.add_argument(
        "--event-id",
        default=None,
        help=(
            "Unique event id used for deduplication. A uuid4 is generated "
            "when omitted, so retries are not deduplicated."
        ),
    )
    parser.add_argument(
        "--event-type",
        default=EVENT_APPROVAL_RESPONSE,
        help=f"Event type (default: {EVENT_APPROVAL_RESPONSE}).",
    )
    parser.add_argument(
        "--approval-id",
        required=True,
        help="Approval id to correlate with the job's current approval request.",
    )
    parser.add_argument(
        "--decision",
        required=True,
        help="Approval decision: APPROVED or REJECTED.",
    )
    parser.add_argument(
        "--reason",
        default=None,
        help="Optional reason (for example for a rejection).",
    )


def _add_cancel_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("job_id", help="Target job id (the Temporal Workflow id).")
    parser.add_argument(
        "--reason",
        default="",
        help="Optional cancellation reason (default: empty).",
    )


def _normalize_argv(argv: list[str] | None) -> list[str]:
    args = list(sys.argv[1:] if argv is None else argv)
    if not args:
        return ["--help"]
    if args[0] in _OPERATIONS or args[0] in _HELP_FLAGS:
        return args
    return ["run", *args]


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="agent-job",
        description=(
            "Create and inspect durable agent jobs on Temporal. Job ids are "
            "deterministic from tenant + idempotency key."
        ),
    )
    subparsers = parser.add_subparsers(dest="operation", required=True)
    create_parser = subparsers.add_parser(
        "create",
        help="Start a job and print its job id without waiting for the result.",
    )
    _add_job_arguments(create_parser)
    status_parser = subparsers.add_parser(
        "status", help="Show the state of a running or closed job."
    )
    status_parser.add_argument("job_id", help="Job id returned by create.")
    run_parser = subparsers.add_parser(
        "run", help="Create a job and wait for its terminal result."
    )
    _add_job_arguments(run_parser)
    event_parser = subparsers.add_parser(
        "event",
        help="Submit an external approval event to a waiting job.",
    )
    _add_event_arguments(event_parser)
    cancel_parser = subparsers.add_parser(
        "cancel",
        help="Request cancellation of a running or queued job.",
    )
    _add_cancel_arguments(cancel_parser)
    return parser.parse_args(_normalize_argv(argv))



def build_job_input(
    *,
    question: str,
    tenant: str = DEFAULT_TENANT,
    idempotency_key: str | None = None,
    deadline_seconds: int = DEFAULT_DEADLINE_SECONDS,
    priority: int = DEFAULT_PRIORITY,
    max_steps: int = DEFAULT_MAX_STEPS,
    require_approval: bool = False,
    document_ids: list[str] | None = None,
    job_id: str | None = None,
    scheduler_id: str | None = None,
    now: datetime | None = None,
) -> JobInput:
    """Build a JobInput with a deterministic job ID and accepted metadata."""
    question = question.strip()
    if not question:
        raise ValueError("the question must not be empty")
    tenant = tenant.strip()
    if not tenant:
        raise ValueError("--tenant must not be empty")
    key = (idempotency_key or "").strip() or f"auto-{uuid.uuid4()}"
    derived_id = job_id_for(tenant, key)
    if job_id is not None and job_id != derived_id:
        raise ValueError(
            f"--job-id {job_id!r} does not match the deterministic job id "
            f"{derived_id!r} derived from --tenant and --idempotency-key"
        )
    created_at = now or datetime.now(UTC)
    return JobInput(
        job_id=derived_id,
        tenant_id=tenant,
        created_at=created_at,
        deadline_at=created_at + timedelta(seconds=deadline_seconds),
        priority=priority,
        idempotency_key=key,
        document_ids=list(document_ids or []),
        question=question,
        require_approval=require_approval,
        max_steps=max_steps,
        scheduler_id=scheduler_id,
    )


def _job_from_args(args: argparse.Namespace) -> JobInput:
    return build_job_input(
        question=" ".join(args.question),
        tenant=args.tenant,
        idempotency_key=args.idempotency_key,
        deadline_seconds=args.deadline_seconds,
        priority=args.priority,
        max_steps=args.max_steps,
        require_approval=args.require_approval,
        document_ids=list(args.document_id),
        job_id=args.job_id,
        scheduler_id=args.scheduler_id,
    )


def _print_publication(publication: PublishResult | None) -> None:
    if publication is None:
        return
    print(f"publication: {publication.publication_id} ({publication.uri})")
    print(f"publication_duplicate: {str(publication.duplicate).lower()}")


def _print_created(creation: JobCreation) -> None:
    job = creation.job
    print(f"job_id: {job.job_id}")
    print(f"tenant_id: {job.tenant_id}")
    print(f"idempotency_key: {job.idempotency_key}")
    print(f"created_at: {job.created_at.isoformat()}")
    print(f"deadline_at: {job.deadline_at.isoformat()}")
    print(f"priority: {job.priority}")
    print(f"max_steps: {job.max_steps}")
    print(f"status: {'existing' if creation.duplicate else 'accepted'}")


def _print_result(result: JobResult) -> None:
    print(f"job_id: {result.job_id}")
    print(f"status: {result.status}")
    print(f"steps_completed: {result.steps_completed}")
    if result.report:
        print(result.report)
    if result.error:
        print(f"error: {result.error}")
    if result.admission_state != "NONE":
        print(f"admission_state: {result.admission_state}")
    if result.permit_id:
        print(f"permit_id: {result.permit_id}")
    if result.queue_position is not None:
        print(f"queue_position: {result.queue_position}")
    if result.report_uri:
        print(f"report_uri: {result.report_uri}")
    if result.draft_id:
        print(f"draft_id: {result.draft_id}")
    if result.rejection_reason:
        print(f"rejection_reason: {result.rejection_reason}")
    _print_publication(result.publication)


def _print_state_view(
    state: JobStateView,
    description_status: Any = None,
) -> None:
    print(f"job_id: {state.job_id}")
    print(f"tenant_id: {state.tenant_id}")
    print(f"status: {state.status}")
    if description_status is not None:
        print(f"workflow_status: {description_status}")
    print(f"step_number: {state.step_number}")
    print(f"admission_state: {state.admission_state}")
    if state.permit_id:
        print(f"permit_id: {state.permit_id}")
    if state.queue_position is not None:
        print(f"queue_position: {state.queue_position}")
    print(f"deadline_at: {state.deadline_at.isoformat()}")
    if state.approval_id:
        print(f"approval_id: {state.approval_id}")
    if state.approval_result:
        print(f"approval_result: {state.approval_result}")
    if state.draft_id:
        print(f"draft_id: {state.draft_id}")
    if state.draft_uri:
        print(f"draft_uri: {state.draft_uri}")
    if state.rejection_reason:
        print(f"rejection_reason: {state.rejection_reason}")
    if state.report_uri:
        print(f"report_uri: {state.report_uri}")
    if state.error:
        print(f"error: {state.error}")
    _print_publication(state.publication)



def _status_name(value: Any) -> str:
    name = getattr(value, "name", None)
    if isinstance(name, str):
        return name.removeprefix("WORKFLOW_EXECUTION_STATUS_")
    try:
        return WorkflowExecutionStatus.Name(value).removeprefix(
            "WORKFLOW_EXECUTION_STATUS_"
        )
    except Exception:  # noqa: BLE001 - display-only fallback
        return str(value)


async def get_status(client: Client, job_id: str) -> JobStateView | JobResult:
    """Return running state via get_state query or terminal result if closed."""
    handle = client.get_workflow_handle(job_id, result_type=JobResult)
    description = await handle.describe()
    if description.status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING:
        return await handle.query(AgentJobWorkflow.get_state)
    if description.status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED:
        return JobResult(
            job_id=job_id,
            status=STATUS_CANCELLED,
            steps_completed=0,
            error=ERROR_CANCELLED,
        )
    return await handle.result()


async def _closed_job_status(handle: Any, description: Any) -> str:
    """Return the job status for a closed Workflow execution."""
    if description.status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED:
        return STATUS_CANCELLED
    if description.status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED:
        try:
            result = await handle.result()
        except WorkflowFailureError:
            return STATUS_FAILED
        return result.status
    if description.status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED:
        return STATUS_FAILED
    if description.status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
        return STATUS_TIMED_OUT
    return _status_name(description.status)


async def _print_status(client: Client, job_id: str) -> int:
    handle = client.get_workflow_handle(job_id, result_type=JobResult)
    try:
        description = await handle.describe()
    except RPCError as exc:
        print(f"error: job {job_id!r} not found: {exc}", file=sys.stderr)
        return 1

    workflow_status = _status_name(description.status)
    if description.status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING:
        try:
            state = await handle.query(AgentJobWorkflow.get_state)
        except RuntimeError as exc:
            print(f"job_id: {job_id}")
            print(f"workflow_status: {workflow_status}")
            print(f"status: QUEUED (workflow state not initialized: {exc})")
            return 0
        except RPCError as exc:
            print(f"job_id: {job_id}")
            print(f"workflow_status: {workflow_status}")
            print(f"error: status query failed: {exc}", file=sys.stderr)
            return 1
        _print_state_view(state, workflow_status)
        return 0

    if description.status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED:
        print(f"job_id: {job_id}")
        print(f"workflow_status: {workflow_status}")
        if description.close_time is not None:
            print(f"close_time: {description.close_time.isoformat()}")
        print(f"status: {STATUS_CANCELLED}")
        print(f"error: {ERROR_CANCELLED}")
        return 0

    print(f"workflow_status: {workflow_status}")
    if description.close_time is not None:
        print(f"close_time: {description.close_time.isoformat()}")
    try:
        result = await handle.result()
    except WorkflowFailureError as exc:
        print(f"job_id: {job_id}")
        print(f"error: workflow execution {workflow_status.lower()}: {exc.cause}")
        return 1
    except RPCError as exc:
        print(f"job_id: {job_id}")
        print(f"error: could not fetch terminal result: {exc}", file=sys.stderr)
        return 1
    _print_result(result)
    return 0


async def _submit_event(client: Client, args: argparse.Namespace) -> int:
    job_id = args.job_id or args.event_job_id
    if not job_id:
        print("error: a job id is required", file=sys.stderr)
        return 2
    if args.job_id and args.event_job_id and args.job_id != args.event_job_id:
        print(
            f"error: positional job id {args.job_id!r} does not match "
            f"--job-id {args.event_job_id!r}",
            file=sys.stderr,
        )
        return 2
    event = ApprovalEvent(
        event_id=args.event_id or str(uuid.uuid4()),
        job_id=job_id,
        event_type=args.event_type,
        approval_id=args.approval_id,
        decision=args.decision,
        reason=args.reason,
    )
    handle = client.get_workflow_handle(job_id, result_type=JobResult)
    try:
        ack = await handle.execute_update(AgentJobWorkflow.submit_event, event)
    except WorkflowUpdateFailedError as exc:
        print(
            f"error: event update failed for job {job_id!r}: {exc}",
            file=sys.stderr,
        )
        return 2
    except RPCError as exc:
        print(
            f"error: event submission failed for job {job_id!r}: {exc}",
            file=sys.stderr,
        )
        return 2
    print(f"event_id: {event.event_id}")
    print(f"job_id: {job_id}")
    print(f"accepted: {str(ack.accepted).lower()}")
    print(f"reason: {ack.reason}")
    print(f"status: {ack.status}")
    return 0 if ack.accepted else 1


async def _cancel_job(client: Client, job_id: str, reason: str) -> int:
    handle = client.get_workflow_handle(job_id, result_type=JobResult)
    try:
        description = await handle.describe()
    except RPCError as exc:
        print(f"error: job {job_id!r} not found: {exc}", file=sys.stderr)
        return 1

    workflow_status = _status_name(description.status)
    if description.status != WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING:
        print(f"job_id: {job_id}")
        print(f"workflow_status: {workflow_status}")
        print(f"status: {await _closed_job_status(handle, description)}")
        print("cancel_requested: false")
        return 0

    try:
        await handle.cancel(reason=reason)
    except RPCError as exc:
        print(
            f"error: cancel request failed for job {job_id!r}: {exc}",
            file=sys.stderr,
        )
        return 1
    print(f"job_id: {job_id}")
    print(f"workflow_status: {workflow_status}")
    print("cancel_requested: true")
    if reason:
        print(f"cancel_reason: {reason}")
    return 0


async def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    address = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
    client = await Client.connect(address)

    if args.operation == "status":
        return await _print_status(client, args.job_id)
    if args.operation == "event":
        return await _submit_event(client, args)
    if args.operation == "cancel":
        return await _cancel_job(client, args.job_id, args.reason)

    try:
        job = _job_from_args(args)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc

    try:
        await ensure_scheduler(
            client,
            SchedulerConfig(policy=args.policy),
            task_queue=TASK_QUEUE,
            scheduler_id=args.scheduler_id,
        )
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(str(exc)) from exc

    try:
        creation = await create_job(client, job)
    except IdempotencyConflictError as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(str(exc)) from exc

    if args.operation == "create":
        _print_created(creation)
        return 0

    result = await creation.handle.result()
    _print_created(creation)
    _print_result(result)
    return 0


__all__ = [
    "DEFAULT_DEADLINE_SECONDS",
    "DEFAULT_MAX_STEPS",
    "DEFAULT_PRIORITY",
    "DEFAULT_TENANT",
    "IdempotencyConflictError",
    "JobCreation",
    "build_job_input",
    "create_job",
    "get_status",
    "job_id_for",
    "main",
    "request_fingerprint",
]


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))

