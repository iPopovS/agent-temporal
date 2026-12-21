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
from .models import TASK_QUEUE
from .observability import configure_logging
from .storage import prepare_storage_paths
from .workflows import AgentJobWorkflow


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
    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[AgentJobWorkflow],
        activities=list(ALL_ACTIVITIES),
    )
    print(f"Worker started on {address} (task queue: {TASK_QUEUE}).")
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
