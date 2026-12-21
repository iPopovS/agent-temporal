"""CLI for creating and inspecting durable agent jobs on Temporal.

Operations::

    python -m openviking_agent.temporal.starter create "Who is ...?" --tenant tenant-a --idempotency-key req-123
    python -m openviking_agent.temporal.starter status <job_id>
    python -m openviking_agent.temporal.starter run "Who is ...?" --tenant tenant-a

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
from temporalio.client import Client, WorkflowFailureError
from temporalio.service import RPCError

from .job_creation import (
    IdempotencyConflictError,
    JobCreation,
    create_job,
    job_id_for,
    request_fingerprint,
)
from .models import (
    JobInput,
    JobResult,
    JobStateView,
    PublishResult,
)
from .workflows import AgentJobWorkflow

DEFAULT_TENANT = "tenant-demo"
DEFAULT_DEADLINE_SECONDS = 600
DEFAULT_PRIORITY = 0
DEFAULT_MAX_STEPS = 16

_OPERATIONS = ("create", "status", "run")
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
    return await handle.result()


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


async def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    address = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
    client = await Client.connect(address)

    if args.operation == "status":
        return await _print_status(client, args.job_id)

    try:
        job = _job_from_args(args)
    except ValueError as exc:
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

