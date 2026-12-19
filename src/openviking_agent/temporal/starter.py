"""Start one agent job on the Temporal server and print the result.

Run with::

    python -m openviking_agent.temporal.starter "Who is ...?" --tenant tenant-a
"""

from __future__ import annotations

import argparse
import asyncio
import os
import uuid
from datetime import UTC, datetime, timedelta

from temporalio.client import Client

from .job_registry import IdempotencyConflictError, create_job, get_job_registry
from .models import JobInput, JobResult


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="agent-job",
        description="Start one durable agent job on Temporal.",
    )
    parser.add_argument("question", nargs="+", help="Question for the agent.")
    parser.add_argument("--tenant", default="tenant-demo", help="Tenant id.")
    parser.add_argument(
        "--deadline-seconds", type=int, default=600, help="Job deadline in seconds."
    )
    parser.add_argument("--priority", type=int, default=0, help="Job priority.")
    parser.add_argument(
        "--require-approval",
        action="store_true",
        help="Require human approval before publishing the final report.",
    )
    parser.add_argument(
        "--max-steps", type=int, default=16, help="Maximum agent steps."
    )
    parser.add_argument(
        "--document-id",
        action="append",
        default=[],
        help="Document id in scope (repeatable).",
    )
    parser.add_argument("--job-id", default=None, help="Explicit job id.")
    parser.add_argument(
        "--idempotency-key",
        default=None,
        help=(
            "Idempotency key for job creation, scoped to the tenant. "
            "Defaults to '<tenant>:<job_id>'."
        ),
    )
    return parser.parse_args(argv)


def _build_job(
    args: argparse.Namespace, question: str, *, now: datetime | None = None
) -> JobInput:
    now = now or datetime.now(UTC)
    job_id = args.job_id or f"job-{uuid.uuid4()}"
    idempotency_key = args.idempotency_key or f"{args.tenant}:{job_id}"
    return JobInput(
        job_id=job_id,
        tenant_id=args.tenant,
        created_at=now,
        deadline_at=now + timedelta(seconds=args.deadline_seconds),
        priority=args.priority,
        idempotency_key=idempotency_key,
        document_ids=list(args.document_id),
        question=question,
        require_approval=args.require_approval,
        max_steps=args.max_steps,
    )


async def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    question = " ".join(args.question).strip()
    if not question:
        raise SystemExit("the question must not be empty")

    job = _build_job(args, question)
    address = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
    client = await Client.connect(address)
    try:
        registered = await create_job(client, job, registry=get_job_registry())
    except IdempotencyConflictError as exc:
        raise SystemExit(str(exc)) from exc
    handle = client.get_workflow_handle(registered.job_id, result_type=JobResult)
    result = await handle.result()
    print(f"job_id: {registered.job_id}")
    print(f"status: {result.status}")
    if result.report:
        print(result.report)
    if result.error:
        print(f"error: {result.error}")
    if result.publication:
        print(
            f"publication: {result.publication.publication_id} "
            f"({result.publication.uri})"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
