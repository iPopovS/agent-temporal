"""Test-only Worker process used by the Worker-termination tests/experiment.

Started by the automated failure tests and by
``tests/temporal/worker_restart_experiment.py``. It is never used by the
production Worker: the fake Activities and any fault injection are passed
explicitly in the ``--config`` JSON file (see
``fault_harness.Harness.config_dict``), and no environment variable enables
fault injection.

Run directly to see the arguments, or let a test launch it as a subprocess
and kill it with ``proc.kill()`` to simulate real Worker loss.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys
from datetime import timedelta
from pathlib import Path

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import fault_harness
from temporalio.client import Client
from temporalio.worker import Worker

from openviking_agent.temporal.models import TASK_QUEUE
from openviking_agent.temporal.scheduler import SchedulerWorkflow
from openviking_agent.temporal.workflows import AgentJobWorkflow


def apply_storage_root(storage_root: Path) -> None:
    """Point the isolated report/publication paths at ``storage_root``."""
    reports = storage_root / "reports"
    os.environ["REPORTS_DIR"] = str(reports)
    os.environ["PUBLICATIONS_DB"] = str(reports / "publications.db")
    os.environ["PUBLICATIONS_DIR"] = str(reports / "publications")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--address",
        default=os.getenv("TEMPORAL_ADDRESS", "localhost:7233"),
        help="Temporal frontend address (default: TEMPORAL_ADDRESS).",
    )
    parser.add_argument(
        "--task-queue",
        default=TASK_QUEUE,
        help=f"Task queue to poll (default: {TASK_QUEUE}).",
    )
    parser.add_argument(
        "--storage-root",
        required=True,
        help="Directory that holds this experiment's isolated reports/.",
    )
    parser.add_argument(
        "--config",
        required=True,
        help="Path to the JSON harness config (scripts, fault rules, log).",
    )
    parser.add_argument(
        "--ready-file",
        default=None,
        help="Optional path where the Worker writes pid/label once starting.",
    )
    parser.add_argument(
        "--label",
        default=None,
        help="Optional short label recorded with every event (e.g. worker-1).",
    )
    parser.add_argument(
        "--role",
        choices=("both", "workflow", "activity"),
        default="both",
        help=(
            "Which task-queue role this process polls: both (default), "
            "workflow tasks only, or activity tasks only."
        ),
    )
    parser.add_argument(
        "--max-concurrent-activities",
        type=int,
        default=None,
        help="Worker local safety-net limit for executing Activities.",
    )
    parser.add_argument(
        "--max-concurrent-workflow-tasks",
        type=int,
        default=None,
        help="Worker local safety-net limit for Workflow tasks.",
    )
    parser.add_argument("--log-level", default="WARNING")
    parser.add_argument(
        "--log-file",
        default=None,
        help=(
            "Optional path for structured Workflow JSON log lines with UTC "
            "timestamps (used by the Part 2 experiment to measure event "
            "receipt -> state transition latency). Default: no file."
        ),
    )
    return parser.parse_args(argv)


async def run(args: argparse.Namespace) -> None:
    logging.basicConfig(level=args.log_level.upper())
    if args.log_file:
        log_path = Path(args.log_file)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        handler = logging.FileHandler(log_path, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(created)f %(message)s"))
        workflow_logger = logging.getLogger("temporalio.workflow")
        workflow_logger.setLevel(logging.INFO)
        workflow_logger.addHandler(handler)
        # Keep the structured Workflow lines out of the console; the file is
        # the machine-readable record for the experiment.
        workflow_logger.propagate = False
    apply_storage_root(Path(args.storage_root))
    config = json.loads(Path(args.config).read_text(encoding="utf-8"))
    if args.label:
        config["label"] = args.label
    harness = fault_harness.Harness.from_config(config)
    pid = os.getpid()
    label = harness.label or "test-worker"
    identity = f"{label}-{pid}"

    client = await Client.connect(args.address)
    workflows = (
        [AgentJobWorkflow, SchedulerWorkflow]
        if args.role in ("both", "workflow")
        else []
    )
    activities = (
        fault_harness.build_fake_activities(harness)
        if args.role in ("both", "activity")
        else []
    )
    worker = Worker(
        client,
        task_queue=args.task_queue,
        workflows=workflows,
        activities=activities,
        identity=identity,
        max_concurrent_activities=args.max_concurrent_activities,
        max_concurrent_workflow_tasks=args.max_concurrent_workflow_tasks,
        sticky_queue_schedule_to_start_timeout=timedelta(seconds=1),
    )
    ready = {
        "pid": pid,
        "label": label,
        "role": args.role,
        "identity": identity,
        "task_queue": args.task_queue,
        "address": args.address,
    }
    harness.recorder.record(
        "worker_ready", activity="worker", label=label, data=ready
    )
    if args.ready_file:
        ready_path = Path(args.ready_file)
        ready_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = ready_path.with_name(ready_path.name + ".tmp")
        tmp_path.write_text(json.dumps(ready), encoding="utf-8")
        os.replace(tmp_path, ready_path)
    await worker.run()


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    asyncio.run(run(args))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
