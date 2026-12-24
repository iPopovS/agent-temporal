"""Temporal Worker for the agent-job workflow.

Run with::

    python -m openviking_agent.temporal.worker

The Worker connects to ``TEMPORAL_ADDRESS`` (default ``localhost:7233``) and
registers ``AgentJobWorkflow`` plus its Activities on ``TASK_QUEUE``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os

from temporalio.client import Client
from temporalio.worker import Worker

from .activities import ALL_ACTIVITIES
from .models import TASK_QUEUE, TOTAL_LIMIT
from .observability import configure_logging
from .scheduler import SchedulerWorkflow
from .storage import prepare_storage_paths
from .workflows import AgentJobWorkflow

DEFAULT_MAX_CONCURRENT_ACTIVITIES = 100


def _int_env(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        return max(1, int(raw))
    except ValueError:
        return default


def worker_concurrency_settings() -> tuple[int, int]:
    """Per-Worker concurrency safety-net settings.

    These are local to one Worker process and are NOT the global or per-user
    concurrency limit: the scheduler Workflow enforces ``TOTAL_LIMIT`` and
    ``PER_USER_LIMIT``. ``max_concurrent_activities`` counts executing
    Activities (including storage/publish Activities), not logical steps, and a
    second Worker would double it.
    """
    activities = _int_env(
        "MAX_CONCURRENT_ACTIVITIES", DEFAULT_MAX_CONCURRENT_ACTIVITIES
    )
    workflow_tasks = _int_env(
        "MAX_CONCURRENT_WORKFLOW_TASKS", max(100, TOTAL_LIMIT * 4)
    )
    return activities, workflow_tasks


async def main() -> None:
    # Emit the structured INFO logs (job_id, tenant_id, step_number, activity,
    # attempt) from Workflow code and Activities.
    configure_logging()
    logger = logging.getLogger("openviking_agent.temporal.worker")
    try:
        storage_paths = prepare_storage_paths()
    except OSError as exc:
        raise SystemExit(
            f"Invalid persistent storage path configuration: {exc}"
        ) from exc
    logger.info(
        json.dumps(
            {
                "event": "storage_paths_ready",
                "component": "worker",
                **storage_paths.as_dict(),
            },
            sort_keys=True,
        )
    )
    address = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
    client = await Client.connect(address)
    max_concurrent_activities, max_concurrent_workflow_tasks = (
        worker_concurrency_settings()
    )
    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[AgentJobWorkflow, SchedulerWorkflow],
        activities=list(ALL_ACTIVITIES),
        max_concurrent_activities=max_concurrent_activities,
        max_concurrent_workflow_tasks=max_concurrent_workflow_tasks,
    )
    print(f"Worker started on {address} (task queue: {TASK_QUEUE}).")
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
