"""Experiment-only Temporal worker running the real Activities.

Run with::

    python experiments/real_llm_worker.py

The worker registers ``AgentJobWorkflow`` and the five real Activities on the
task queue from ``REAL_TASK_QUEUE`` (default ``TASK_QUEUE``). It is used by
``experiments/real_llm_experiments.py`` so real-LLM runs can use a unique task
queue and temporary storage/trace directories without touching the production
worker. Production ``openviking_agent.temporal.worker`` is unchanged.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = REPO_ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from temporalio.client import Client
from temporalio.worker import Worker

from openviking_agent.temporal.activities import (
    decide_next_action,
    execute_tool,
    publish_report,
    save_draft,
    save_final_report,
)
from openviking_agent.temporal.logging import configure_logging
from openviking_agent.temporal.models import TASK_QUEUE
from openviking_agent.temporal.workflows import AgentJobWorkflow


def _write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    os.replace(tmp, path)


async def main() -> None:
    configure_logging(
        level=logging.INFO,
        trace_dir=os.getenv("TEMPORAL_TRACE_DIR", "traces"),
    )
    address = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
    task_queue = os.getenv("REAL_TASK_QUEUE", TASK_QUEUE)
    client = await Client.connect(address)
    worker = Worker(
        client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow],
        activities=[
            decide_next_action,
            execute_tool,
            save_draft,
            save_final_report,
            publish_report,
        ],
        # Experiment-only: avoid the default 10s sticky-queue fallback wait
        # after a killed worker so recovery measurements are not dominated by
        # the sticky timeout. Production worker.py keeps the default.
        sticky_queue_schedule_to_start_timeout=timedelta(seconds=1),
    )
    ready_file = os.getenv("REAL_READY_FILE")
    if ready_file:
        _write_json_atomic(
            Path(ready_file),
            {
                "pid": os.getpid(),
                "task_queue": task_queue,
                "temporal_address": address,
                "started_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
                "monotonic": time.monotonic(),
            },
        )
    print(
        f"REAL_WORKER_READY task_queue={task_queue} pid={os.getpid()}",
        flush=True,
    )
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
