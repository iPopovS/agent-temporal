"""Idempotent job creation on Temporal.

The logical job is deduplicated by a deterministic Workflow ID derived from
``tenant_id`` and the caller-supplied ``idempotency_key``::

    job_id = workflow_id = "job-" + sha256(f"{tenant_id}\\0{key}")[:32]

Creation uses Temporal's Workflow ID policies:

* ``id_conflict_policy=USE_EXISTING`` returns the running execution instead of
  failing on a duplicate request;
* ``id_reuse_policy=REJECT_DUPLICATE`` refuses to start a new run after the
  previous execution with the same ID has closed.

The accepted job metadata and a fingerprint of the logical request payload are
stored in the Workflow memo. A duplicate request with the same tenant/key and
the same payload returns the originally accepted job (including its original
``created_at``/``deadline_at``). Reusing the key with a different payload is
rejected with :class:`IdempotencyConflictError`.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any

from temporalio.client import Client, WorkflowHandle
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError

from .models import TASK_QUEUE, JobInput, JobResult
from .workflows import AgentJobWorkflow

JOB_ID_PREFIX = "job-"
JOB_ID_HEX_CHARS = 32

MEMO_JOB_ID = "agent_job_job_id"
MEMO_TENANT_ID = "agent_job_tenant_id"
MEMO_IDEMPOTENCY_KEY = "agent_job_idempotency_key"
MEMO_CREATED_AT = "agent_job_created_at"
MEMO_DEADLINE_AT = "agent_job_deadline_at"
MEMO_PRIORITY = "agent_job_priority"
MEMO_MAX_STEPS = "agent_job_max_steps"
MEMO_REQUIRE_APPROVAL = "agent_job_require_approval"
MEMO_SCHEDULER_ID = "agent_job_scheduler_id"
MEMO_PAYLOAD_FINGERPRINT = "agent_job_payload_fingerprint"


class IdempotencyConflictError(ValueError):
    """Raised when a tenant reuses an idempotency key for another payload."""

    def __init__(self, job: JobInput, existing_job_id: str) -> None:
        self.job_id = existing_job_id
        self.tenant_id = job.tenant_id
        self.idempotency_key = job.idempotency_key
        super().__init__(
            f"idempotency key {job.idempotency_key!r} for tenant "
            f"{job.tenant_id!r} was already used by job {existing_job_id!r} "
            "with a different request payload"
        )


@dataclass(frozen=True)
class JobCreation:
    """Result of idempotent job creation."""

    job: JobInput
    handle: WorkflowHandle[Any, JobResult]
    duplicate: bool = False


def job_id_for(tenant_id: str, idempotency_key: str) -> str:
    """Return the deterministic job/Workflow ID for a tenant and key."""
    digest = hashlib.sha256(
        f"{tenant_id}\0{idempotency_key}".encode()
    ).hexdigest()[:JOB_ID_HEX_CHARS]
    return f"{JOB_ID_PREFIX}{digest}"


def request_fingerprint(job: JobInput) -> str:
    """Hash the logical request payload.

    Dynamically generated fields (``job_id``, ``created_at``, ``deadline_at``)
    are excluded so an identical retry produces the same fingerprint. The
    requested deadline duration (``deadline_at - created_at``) is stable request
    data and is included, so reusing a key with a different deadline duration is
    detected as a conflicting payload.
    """
    payload = {
        "question": job.question,
        "document_ids": sorted(job.document_ids),
        "require_approval": job.require_approval,
        "max_steps": job.max_steps,
        "priority": job.priority,
        "scheduler_id": job.scheduler_id or "",
        "deadline_seconds": round(
            (job.deadline_at - job.created_at).total_seconds(), 6
        ),
    }
    canonical = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def job_memo(job: JobInput) -> dict[str, Any]:
    """Return the Workflow memo carrying accepted metadata and fingerprint."""
    return {
        MEMO_JOB_ID: job.job_id,
        MEMO_TENANT_ID: job.tenant_id,
        MEMO_IDEMPOTENCY_KEY: job.idempotency_key,
        MEMO_CREATED_AT: job.created_at.isoformat(),
        MEMO_DEADLINE_AT: job.deadline_at.isoformat(),
        MEMO_PRIORITY: job.priority,
        MEMO_MAX_STEPS: job.max_steps,
        MEMO_REQUIRE_APPROVAL: job.require_approval,
        MEMO_SCHEDULER_ID: job.scheduler_id,
        MEMO_PAYLOAD_FINGERPRINT: request_fingerprint(job),
    }


def _memo_datetime(value: Any, fallback: datetime) -> datetime:
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            return fallback
    return fallback


async def _decode_memo(client: Client, raw_memo: Any) -> dict[str, Any]:
    decoded: dict[str, Any] = {}
    if raw_memo is None:
        return decoded
    for key, payload in raw_memo.fields.items():
        values = await client.data_converter.decode([payload])
        if values:
            decoded[key] = values[0]
    return decoded


async def _accepted_job(
    client: Client,
    handle: WorkflowHandle[Any, Any],
    incoming: JobInput,
) -> JobInput:
    """Return the accepted job, rejecting conflicting payload reuse."""
    description = await handle.describe()
    raw_info = getattr(description, "raw_info", None)
    raw_memo = getattr(raw_info, "memo", None)
    memo = await _decode_memo(client, raw_memo)

    stored_fingerprint = memo.get(MEMO_PAYLOAD_FINGERPRINT)
    if stored_fingerprint and stored_fingerprint != request_fingerprint(incoming):
        raise IdempotencyConflictError(
            incoming, str(memo.get(MEMO_JOB_ID, incoming.job_id))
        )
    if not memo:
        # Existing execution started without job metadata (for example by a
        # direct start_workflow in tests): the deterministic ID still
        # deduplicates, but payload comparison/original timestamps are absent.
        return incoming

    return replace(
        incoming,
        job_id=str(memo.get(MEMO_JOB_ID, incoming.job_id)),
        tenant_id=str(memo.get(MEMO_TENANT_ID, incoming.tenant_id)),
        idempotency_key=str(
            memo.get(MEMO_IDEMPOTENCY_KEY, incoming.idempotency_key)
        ),
        created_at=_memo_datetime(memo.get(MEMO_CREATED_AT), incoming.created_at),
        deadline_at=_memo_datetime(
            memo.get(MEMO_DEADLINE_AT), incoming.deadline_at
        ),
        priority=int(memo.get(MEMO_PRIORITY, incoming.priority)),
        max_steps=int(memo.get(MEMO_MAX_STEPS, incoming.max_steps)),
        require_approval=bool(
            memo.get(MEMO_REQUIRE_APPROVAL, incoming.require_approval)
        ),
        scheduler_id=memo.get(MEMO_SCHEDULER_ID, incoming.scheduler_id),
    )


async def create_job(
    client: Client,
    job: JobInput,
    *,
    task_queue: str = TASK_QUEUE,
) -> JobCreation:
    """Create one logical job, deduplicated by tenant + idempotency key."""
    expected_id = job_id_for(job.tenant_id, job.idempotency_key)
    if job.job_id != expected_id:
        raise ValueError(
            f"job_id {job.job_id!r} does not match the deterministic id "
            f"{expected_id!r} for tenant/key"
        )

    duplicate = False
    try:
        handle = await client.start_workflow(
            AgentJobWorkflow.run,
            job,
            id=job.job_id,
            task_queue=task_queue,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            memo=job_memo(job),
            result_type=JobResult,
        )
    except WorkflowAlreadyStartedError:
        duplicate = True
        handle = client.get_workflow_handle(job.job_id, result_type=JobResult)

    accepted = await _accepted_job(client, handle, job)
    duplicate = duplicate or accepted.created_at != job.created_at
    return JobCreation(job=accepted, handle=handle, duplicate=duplicate)


__all__ = [
    "JOB_ID_HEX_CHARS",
    "JOB_ID_PREFIX",
    "IdempotencyConflictError",
    "JobCreation",
    "create_job",
    "job_id_for",
    "job_memo",
    "request_fingerprint",
]

