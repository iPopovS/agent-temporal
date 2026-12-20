"""Temporal Worker for the agent-job workflow.

Run with::

    python -m openviking_agent.temporal.worker

The Worker connects to ``TEMPORAL_ADDRESS`` (default ``localhost:7233``) and
registers ``AgentJobWorkflow`` plus its Activities on ``TASK_QUEUE``.
"""

from __future__ import annotations

import asyncio
import logging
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
from .logging import configure_logging, log_event
from .models import TASK_QUEUE
from .workflows import AgentJobWorkflow

logger = logging.getLogger(__name__)


async def main() -> None:
    configure_logging(
        level=logging.INFO,
        trace_dir=os.getenv("TEMPORAL_TRACE_DIR", "traces"),
    )
    address = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
    log_event(
        logger,
        logging.INFO,
        "worker_starting",
        outcome="started",
        details={"temporal_address": address, "task_queue": TASK_QUEUE},
    )
    started = False
    try:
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
        log_event(
            logger,
            logging.INFO,
            "worker_started",
            outcome="started",
            details={"temporal_address": address, "task_queue": TASK_QUEUE},
        )
        started = True
        await worker.run()
    except Exception as exc:
        log_event(
            logger,
            logging.ERROR,
            "worker_failed",
            outcome="failed",
            error=exc,
            details={"temporal_address": address, "task_queue": TASK_QUEUE},
        )
        raise
    finally:
        if started:
            log_event(
                logger,
                logging.INFO,
                "worker_stopped",
                outcome="stopped",
                details={"temporal_address": address, "task_queue": TASK_QUEUE},
            )


if __name__ == "__main__":
    asyncio.run(main())
