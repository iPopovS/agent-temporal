"""Temporal Worker for the agent-job workflow.

Run with::

    python -m openviking_agent.temporal.worker

The Worker connects to ``TEMPORAL_ADDRESS`` (default ``localhost:7233``) and
registers ``AgentJobWorkflow`` plus its Activities on ``TASK_QUEUE``.
"""

from __future__ import annotations

import asyncio
import os

from temporalio.client import Client
from temporalio.worker import Worker

from .activities import (
    decide_next_action,
    execute_tool,
    publish_report,
    save_draft,
    save_final_report,
)
from .models import TASK_QUEUE
from .workflows import AgentJobWorkflow


async def main() -> None:
    address = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
    client = await Client.connect(address)
    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[AgentJobWorkflow],
        activities=[
            decide_next_action,
            execute_tool,
            save_draft,
            save_final_report,
            publish_report,
        ],
    )
    print(f"Worker started on {address} (task queue: {TASK_QUEUE}).")
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
