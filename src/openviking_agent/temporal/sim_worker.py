"""Test-only Temporal worker running deterministic simulator Activities.

Run with::

    python -m openviking_agent.temporal.sim_worker

The worker registers ``AgentJobWorkflow``, the simulator Activities, and the
real local storage Activities (``save_draft`` / ``save_final_report``). It is
used only by recovery experiments and tests; production workers use
``openviking_agent.temporal.worker``.

For the strict ``between_steps_kill`` experiment, this module installs a
test-only wrapper around ``temporalio.worker._workflow._WorkflowWorker``'s
per-activation handler. The wrapper pauses before processing the workflow task
activation that resolves a configured Activity result, so the harness can kill
the worker after the previous Activity's ``ActivityTaskCompleted`` event and
before the next Activity is scheduled or started. This relies on Temporal
Python 1.38.0 internals and is never installed by the production worker.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import temporalio.worker._workflow as _workflow_module
from temporalio.client import Client
from temporalio.worker import Worker

from .activities import save_draft, save_final_report
from .models import TASK_QUEUE, ToolResult
from .simulators import (
    load_sim_config,
    sim_decide_next_action,
    sim_execute_tool,
    sim_publish_report,
)
from .workflows import AgentJobWorkflow

_PAUSED_ONCE = False


def _write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    os.replace(tmp, path)


def _decode_tool_result(worker_self: Any, payload: Any) -> ToolResult | None:
    try:
        decoded = worker_self._data_converter.payload_converter.from_payload(
            payload, ToolResult
        )
    except Exception:  # noqa: BLE001 - best-effort decode for test hook
        return None
    return decoded if isinstance(decoded, ToolResult) else None


def _install_workflow_task_pause(pause_config: dict[str, Any]) -> None:
    """Pause before processing a matching workflow task activation.

    The marker file is written before blocking. On a restarted worker the
    marker already exists, so the wrapper skips pausing and processes the
    pending workflow task normally.
    """
    marker_file = Path(str(pause_config["marker_file"]))
    on = str(pause_config.get("on", "tool_result"))
    target_tool = pause_config.get("tool_name")
    target_index = int(pause_config.get("index", 1))
    timeout_seconds = float(pause_config.get("timeout_seconds", 30.0))
    match_count = 0
    original = _workflow_module._WorkflowWorker._handle_activation

    async def _handle_activation(self: Any, act: Any) -> None:
        nonlocal match_count
        global _PAUSED_ONCE
        if not _PAUSED_ONCE and not marker_file.exists():
            for job in act.jobs:
                if not job.HasField("resolve_activity"):
                    continue
                resolution = job.resolve_activity.result
                if not resolution.HasField("completed"):
                    continue
                decoded = _decode_tool_result(self, resolution.completed.result)
                if on == "tool_result":
                    if not isinstance(decoded, ToolResult):
                        continue
                    if target_tool and decoded.tool_name != target_tool:
                        continue
                elif on != "any_activity_result":
                    continue
                match_count += 1
                if match_count != target_index:
                    continue
                _PAUSED_ONCE = True
                marker = {
                    "timestamp": datetime.now(UTC).isoformat(timespec="milliseconds"),
                    "monotonic": time.monotonic(),
                    "pid": os.getpid(),
                    "activity": "workflow_task_pause",
                    "outcome": "paused",
                    "match_index": match_count,
                    "on": on,
                    "tool_name": decoded.tool_name
                    if isinstance(decoded, ToolResult)
                    else None,
                    "activation_jobs": [job.WhichOneof("variant") for job in act.jobs],
                    "run_id": act.run_id,
                    "timeout_seconds": timeout_seconds,
                    "marker_file": str(marker_file),
                }
                _write_json_atomic(marker_file, marker)
                deadline = time.monotonic() + timeout_seconds
                while time.monotonic() < deadline:
                    await asyncio.sleep(0.05)
                break
        return await original(self, act)

    _workflow_module._WorkflowWorker._handle_activation = _handle_activation


async def main() -> None:
    logging.basicConfig(level=logging.WARNING)
    address = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
    task_queue = os.getenv("SIM_TASK_QUEUE", TASK_QUEUE)
    config = load_sim_config()
    pause_config = config.get("workflow_task_pause")
    if isinstance(pause_config, dict) and pause_config.get("marker_file"):
        _install_workflow_task_pause(pause_config)

    client = await Client.connect(address)
    worker = Worker(
        client,
        task_queue=task_queue,
        workflows=[AgentJobWorkflow],
        activities=[
            sim_decide_next_action,
            sim_execute_tool,
            save_draft,
            save_final_report,
            sim_publish_report,
        ],
        # Test-only: avoid the default 10s sticky-queue fallback wait after a
        # killed worker so recovery experiments stay fast.
        sticky_queue_schedule_to_start_timeout=timedelta(seconds=1),
    )
    ready_file = os.getenv("SIM_READY_FILE")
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
        f"SIM_WORKER_READY task_queue={task_queue} pid={os.getpid()}",
        flush=True,
    )
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())


__all__ = ["main"]
