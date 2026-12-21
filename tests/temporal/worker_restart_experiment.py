"""Worker-restart integration experiment against the running Temporal Server.

Reproduces the two recovery scenarios with real Worker OS processes started
from ``tests/temporal/worker_process.py`` and killed with ``Process.kill()``:

1. Worker terminated between steps (no approval or other event input): step 0
   completes and is durably recorded in Temporal history, Worker 1 is stopped
   before step 1 starts, Worker 2 starts on the same task queue, replays the
   existing Workflow from history and executes step 1; step 0 is not repeated.
   Worker 1 runs the two normal task-queue roles as two processes (a
   workflow-task role and an activity-task role); the workflow-task role is
   stopped while the slow step-0 tool runs so step 1 cannot be scheduled until
   Worker 2 is running, and the activity-task role is stopped after step 0's
   ActivityTaskCompleted is recorded. No approval response, update, signal or
   state change is sent; the harness only stops and starts Workers.
2. Worker terminated during an Activity: a slow tool Activity is running when
   Worker 1 is hard-killed; Worker 2 starts on the same task queue. Temporal's
   configured Start-To-Close timeout detects the lost attempt and retries it.

This script connects to the already-running Temporal Server
(``--address`` / ``TEMPORAL_ADDRESS``, default ``localhost:7233``); it does
**not** start another Temporal deployment. Each run uses its own task queue
and an isolated temporary directory for ``REPORTS_DIR``/``PUBLICATIONS_DB``/
``PUBLICATIONS_DIR`` (never the repository's ``reports/`` or ``data/``).

All Activities are deterministic simulated fakes: wall-clock timings are real,
but **no real LLM/API calls or token consumption are measured**. The lost
attempt's external outcome is uncertain, so the tool computation may run twice.
The JSON summary printed at the end includes the measured timings and attempt
counts.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import fault_harness
from temporalio.client import Client

from openviking_agent.temporal.models import STATUS_SUCCEEDED
from openviking_agent.temporal.workflows import TOOL_POLICY, AgentJobWorkflow

SIMULATED_NOTE = (
    "Deterministic simulated LLM/tool Activities only: wall-clock timings are "
    "real, but no real LLM/API calls or token consumption are measured."
)


async def _kill(process: subprocess.Popen | None) -> None:
    if process is not None and process.poll() is None:
        process.kill()
        await asyncio.to_thread(process.wait, 15)


def _start_worker(
    *,
    address: str,
    task_queue: str,
    storage_root: Path,
    config_path: Path,
    label: str,
    role: str = "both",
) -> tuple[subprocess.Popen, Path]:
    ready_file = config_path.with_name(f"{label}.ready.json")
    process = fault_harness.spawn_worker_process(
        address=address,
        task_queue=task_queue,
        storage_root=storage_root,
        config_path=config_path,
        label=label,
        ready_file=ready_file,
        role=role,
    )
    return process, ready_file


async def _wait_ready(
    ready_file: Path, process: subprocess.Popen, *, description: str
) -> None:
    def ready() -> bool:
        if process.poll() is not None:
            raise RuntimeError(
                f"{description}: worker process exited with {process.returncode}"
            )
        return ready_file.is_file()

    await fault_harness.wait_until(ready, timeout=30, description=description)


def _attempt_counts(
    records: list[fault_harness.ActivityRecord], job_id: str
) -> dict[str, int]:
    counts: dict[str, int] = {}
    for record in fault_harness.filter_records(
        records, event="started", job_id=job_id
    ):
        counts[record.activity] = counts.get(record.activity, 0) + 1
    return dict(sorted(counts.items()))


def _publication_counts(storage_root: Path) -> dict[str, int]:
    reports = storage_root / "reports"
    db_path = reports / "publications.db"
    rows = keys = pub_ids = 0
    if db_path.is_file():
        with sqlite3.connect(db_path) as conn:
            rows = conn.execute("SELECT COUNT(*) FROM publications").fetchone()[0]
            keys = conn.execute(
                "SELECT COUNT(DISTINCT idempotency_key) FROM publications"
            ).fetchone()[0]
            pub_ids = conn.execute(
                "SELECT COUNT(DISTINCT publication_id) FROM publications"
            ).fetchone()[0]
    artifacts = len(list((reports / "publications").glob("*.json")))
    return {
        "rows": rows,
        "distinct_idempotency_keys": keys,
        "distinct_publication_ids": pub_ids,
        "duplicate_logical_publications": rows - keys,
        "artifacts": artifacts,
    }


async def run_baseline(
    client: Client, address: str, work_dir: Path
) -> dict[str, Any]:
    """Run one simulated job with no failure to measure baseline timing."""
    scenario_dir = work_dir / "baseline"
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-baseline")
    job = fault_harness.make_job()
    harness = fault_harness.Harness(
        scripts=fault_harness.DecisionScripts(
            [
                fault_harness.DecisionScript(
                    job_id=job.job_id,
                    step_number=0,
                    action=fault_harness.SCRIPT_TOOL,
                    tool_name="keyword_search",
                    arguments={"query": "ozempic"},
                ),
                fault_harness.DecisionScript(
                    job_id=job.job_id,
                    step_number=1,
                    action=fault_harness.SCRIPT_COMPLETE,
                    report="Baseline simulated answer.",
                ),
            ]
        ),
        recorder=fault_harness.EventRecorder(path=event_log),
        label="baseline-worker",
    )
    config = fault_harness.write_harness_config(
        scenario_dir / "baseline-worker.json", harness
    )
    process, ready_file = _start_worker(
        address=address,
        task_queue=task_queue,
        storage_root=storage_root,
        config_path=config,
        label="baseline-worker",
    )
    try:
        await _wait_ready(
            ready_file, process, description="baseline worker ready"
        )
        started_at = time.monotonic()
        handle = await client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        result = await asyncio.wait_for(handle.result(), timeout=60)
        completed_at = time.monotonic()
    finally:
        await _kill(process)

    assert result.status == STATUS_SUCCEEDED
    records = fault_harness.read_events(event_log)
    attempts = _attempt_counts(records, job.job_id)
    publication = _publication_counts(storage_root)
    assert attempts == {
        "decide_next_action": 2,
        "execute_tool": 1,
        "publish_report": 1,
        "save_final_report": 1,
    }
    assert publication["rows"] == 1
    assert publication["duplicate_logical_publications"] == 0
    return {
        "scenario": "baseline_no_failure",
        "simulated": True,
        "job_id": job.job_id,
        "task_queue": task_queue,
        "status": result.status,
        "metrics": {
            "simulated_job_completion_seconds": round(
                completed_at - started_at, 3
            ),
            "simulated_activity_attempts": attempts,
            "simulated_tool_attempts": attempts.get("execute_tool", 0),
            "publication": publication,
        },
    }


async def run_between_steps(
    client: Client, address: str, work_dir: Path, baseline: dict[str, Any]
) -> dict[str, Any]:
    # Scenario 1: Worker 1 is stopped between steps (no approval/event input).
    # Worker 1 runs the two normal task-queue roles as two processes on the
    # same task queue: a workflow-task role and an activity-task role. The
    # step-0 tool Activity is controllably slow; once it is running, the
    # workflow-task role is stopped (no workflow task is in flight), then the
    # activity role finishes step 0 so ActivityTaskCompleted is durably
    # recorded, then the activity role is stopped. Worker 2 (both roles, one
    # process) starts on the same task queue, replays the Workflow from history
    # and runs step 1. No approval, update, signal or state change is sent.
    scenario_dir = work_dir / "between_steps"
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-between-steps")
    job = fault_harness.make_job()
    scripts = fault_harness.DecisionScripts(
        [
            fault_harness.DecisionScript(
                job_id=job.job_id,
                step_number=0,
                action=fault_harness.SCRIPT_TOOL,
                tool_name="keyword_search",
                arguments={"query": "ozempic"},
            ),
            fault_harness.DecisionScript(
                job_id=job.job_id,
                step_number=1,
                action=fault_harness.SCRIPT_COMPLETE,
                report="Between-steps answer (experiment).",
            ),
        ]
    )
    slow_tool = fault_harness.FaultRule(
        activity="execute_tool",
        action=fault_harness.FAULT_SLEEP,
        step_number=0,
        attempt=1,
        delay_seconds=3.0,
    )
    worker_1_workflow = fault_harness.Harness(
        scripts=scripts,
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1-workflow",
    )
    worker_1_activity = fault_harness.Harness(
        scripts=scripts,
        plan=fault_harness.FaultPlan((slow_tool,)),
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    worker_2 = fault_harness.Harness(
        scripts=scripts,
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-2",
    )
    config_wf = fault_harness.write_harness_config(
        scenario_dir / "worker-1-workflow.json", worker_1_workflow
    )
    config_act = fault_harness.write_harness_config(
        scenario_dir / "worker-1-activity.json", worker_1_activity
    )
    config_2 = fault_harness.write_harness_config(
        scenario_dir / "worker-2.json", worker_2
    )
    processes: list[subprocess.Popen] = []
    try:
        workflow_process, ready_wf = _start_worker(
            address=address,
            task_queue=task_queue,
            storage_root=storage_root,
            config_path=config_wf,
            label="worker-1-workflow",
            role="workflow",
        )
        processes.append(workflow_process)
        activity_process, ready_act = _start_worker(
            address=address,
            task_queue=task_queue,
            storage_root=storage_root,
            config_path=config_act,
            label="worker-1",
            role="activity",
        )
        processes.append(activity_process)
        await _wait_ready(
            ready_wf, workflow_process, description="worker-1 workflow role ready"
        )
        await _wait_ready(
            ready_act, activity_process, description="worker-1 activity role ready"
        )

        started_at = time.time()
        handle = await client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )

        def tool_started() -> list[Any]:
            return fault_harness.filter_records(
                fault_harness.read_events(event_log),
                event="started",
                activity="execute_tool",
                step_number=0,
                label="worker-1",
            )

        await fault_harness.wait_until(
            tool_started,
            timeout=30,
            description="step 0 execute_tool running on worker-1",
        )

        # Stop Worker 1's workflow-task role while step 0 is in flight.
        workflow_process.kill()
        await asyncio.to_thread(workflow_process.wait, 15)
        workflow_role_stopped_at = time.time()

        async def step_0_durably_recorded() -> Any:
            history = await fault_harness.fetch_history_events(handle)
            entries = fault_harness.summarize_activity_history(history)
            completed = fault_harness.select_history_events(
                entries, activity_type="execute_tool", event="completed"
            )
            return entries if completed else None

        history_before_worker_2 = await fault_harness.wait_until(
            step_0_durably_recorded,
            timeout=30,
            description="step 0 recorded in Temporal history",
        )
        step_0_recorded_at = time.time()
        scheduled_before = fault_harness.select_history_events(
            history_before_worker_2, event="scheduled"
        )
        assert [entry.activity_type for entry in scheduled_before] == [
            "decide_next_action",
            "execute_tool",
        ]

        # Stop Worker 1's activity role: Worker 1 is now fully stopped, no
        # Activity is in flight, step 0 is durable and step 1 has not started.
        activity_process.kill()
        await asyncio.to_thread(activity_process.wait, 15)
        worker_1_stopped_at = time.time()

        process_2, ready_2 = _start_worker(
            address=address,
            task_queue=task_queue,
            storage_root=storage_root,
            config_path=config_2,
            label="worker-2",
            role="both",
        )
        processes.append(process_2)
        await _wait_ready(ready_2, process_2, description="worker-2 ready")
        worker_2_ready_at = time.time()

        result = await asyncio.wait_for(handle.result(), timeout=60)
        completed_at = time.time()
        history = await fault_harness.fetch_history_events(handle)
    finally:
        for process in processes:
            await _kill(process)

    assert result.status == STATUS_SUCCEEDED
    assert result.report == "Between-steps answer (experiment)."
    records = fault_harness.read_events(event_log)
    attempts = _attempt_counts(records, job.job_id)
    publication = _publication_counts(storage_root)
    assert attempts == {
        "decide_next_action": 2,
        "execute_tool": 1,
        "publish_report": 1,
        "save_final_report": 1,
    }
    # Step 0 ran once on Worker 1 and was not repeated by Worker 2.
    assert (
        fault_harness.filter_records(records, label="worker-2", step_number=0)
        == []
    )
    for activity in ("decide_next_action", "execute_tool"):
        assert {
            (record.attempt, record.event, record.label)
            for record in fault_harness.filter_records(
                records, activity=activity, step_number=0
            )
        } == {(1, "started", "worker-1"), (1, "completed", "worker-1")}
    assert (
        fault_harness.filter_records(records, label="worker-1", step_number=1)
        == []
    )
    step_1 = fault_harness.filter_records(records, step_number=1)
    assert {record.label for record in step_1} == {"worker-2"}

    summary = fault_harness.summarize_activity_history(history)
    assert [
        entry
        for entry in summary
        if entry.event in ("failed", "timed_out", "canceled")
    ] == []
    scheduled_counts: dict[str, int] = {}
    for entry in fault_harness.select_history_events(summary, event="scheduled"):
        scheduled_counts[entry.activity_type] = (
            scheduled_counts.get(entry.activity_type, 0) + 1
        )
    assert scheduled_counts == {
        "decide_next_action": 2,
        "execute_tool": 1,
        "save_final_report": 1,
        "publish_report": 1,
    }
    started = fault_harness.select_history_events(summary, event="started")
    assert [entry.activity_type for entry in started] == [
        "decide_next_action",
        "execute_tool",
        "decide_next_action",
        "save_final_report",
        "publish_report",
    ]
    identities = [entry.identity or "" for entry in started]
    assert all(identity.startswith("worker-1-") for identity in identities[:2])
    assert all(identity.startswith("worker-2-") for identity in identities[2:])
    assert all(entry.attempt == 1 for entry in started)

    assert publication["rows"] == 1
    assert publication["artifacts"] == 1
    assert publication["duplicate_logical_publications"] == 0

    step_0_after_restart = [
        record
        for record in records
        if record.step_number == 0 and record.label == "worker-2"
    ]
    step_1_started = [
        record
        for record in records
        if record.step_number == 1
        and record.activity == "decide_next_action"
        and record.event == "started"
    ]
    assert step_1_started, "step 1 decision must have started on worker-2"
    baseline_attempts = baseline["metrics"]["simulated_activity_attempts"]
    return {
        "scenario": "worker_terminated_between_steps",
        "simulated": True,
        "note": (
            SIMULATED_NOTE
            + " No approval response, update, signal or manual state change is"
            " used; Worker 2 resumes the existing Workflow by polling the same"
            " task queue."
        ),
        "job_id": job.job_id,
        "task_queue": task_queue,
        "status": result.status,
        "harness_approval_events_supplied": 0,
        "metrics": {
            "baseline_simulated_job_completion_seconds": baseline["metrics"][
                "simulated_job_completion_seconds"
            ],
            "restart_simulated_job_completion_seconds": round(
                completed_at - started_at, 3
            ),
            "worker_1_workflow_role_stopped_to_step_0_recorded_seconds": round(
                step_0_recorded_at - workflow_role_stopped_at, 3
            ),
            "worker_down_seconds": round(
                worker_2_ready_at - worker_1_stopped_at, 3
            ),
            "step_0_recorded_to_worker_1_stopped_seconds": round(
                worker_1_stopped_at - step_0_recorded_at, 3
            ),
            "replacement_worker_ready_to_resumed_processing_seconds": round(
                step_1_started[0].timestamp - worker_2_ready_at, 3
            ),
            "step_0_recorded_to_step_1_started_seconds": round(
                step_1_started[0].timestamp - step_0_recorded_at, 3
            ),
            "simulated_activity_attempts": attempts,
            "baseline_simulated_activity_attempts": baseline_attempts,
            "extra_simulated_activity_attempts": sum(attempts.values())
            - sum(baseline_attempts.values()),
            "step_0_attempts_after_restart": len(step_0_after_restart),
            "duplicate_logical_publications": publication[
                "duplicate_logical_publications"
            ],
            "publication": publication,
        },
    }


async def run_during_activity(
    client: Client, address: str, work_dir: Path, baseline: dict[str, Any]
) -> dict[str, Any]:
    """Hard-kill Worker 1 during a slow tool Activity; Temporal retries it."""
    scenario_dir = work_dir / "during_activity"
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-during-activity")
    job = fault_harness.make_job()
    scripts = fault_harness.DecisionScripts(
        [
            fault_harness.DecisionScript(
                job_id=job.job_id,
                step_number=0,
                action=fault_harness.SCRIPT_TOOL,
                tool_name="read_file",
                arguments={
                    "uri": "viking://resources/multihoprag/doc/article.md"
                },
            ),
            fault_harness.DecisionScript(
                job_id=job.job_id,
                step_number=1,
                action=fault_harness.SCRIPT_COMPLETE,
                report="Recovered after Worker replacement (experiment).",
            ),
        ]
    )
    slow_tool = fault_harness.FaultRule(
        activity="execute_tool",
        action=fault_harness.FAULT_SLEEP,
        step_number=0,
        attempt=1,
        delay_seconds=60.0,
    )
    worker_1 = fault_harness.Harness(
        scripts=scripts,
        plan=fault_harness.FaultPlan((slow_tool,)),
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    worker_2 = fault_harness.Harness(
        scripts=scripts,
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-2",
    )
    config_1 = fault_harness.write_harness_config(
        scenario_dir / "worker-1.json", worker_1
    )
    config_2 = fault_harness.write_harness_config(
        scenario_dir / "worker-2.json", worker_2
    )
    processes: list[subprocess.Popen] = []
    try:
        process_1, ready_1 = _start_worker(
            address=address,
            task_queue=task_queue,
            storage_root=storage_root,
            config_path=config_1,
            label="worker-1",
        )
        processes.append(process_1)
        await _wait_ready(ready_1, process_1, description="worker-1 ready")

        started_at = time.time()
        handle = await client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )

        def started_attempt(attempt: int, label: str) -> list[Any]:
            return fault_harness.filter_records(
                fault_harness.read_events(event_log),
                event="started",
                activity="execute_tool",
                step_number=0,
                attempt=attempt,
                label=label,
            )

        await fault_harness.wait_until(
            lambda: started_attempt(attempt=1, label="worker-1"),
            timeout=60,
            description="slow execute_tool attempt 1 running on worker-1",
        )

        # Hard-kill the Worker process while the tool Activity is running: no
        # graceful shutdown and no Activity completion are sent.
        process_1.kill()
        await asyncio.to_thread(process_1.wait, 15)
        killed_at = time.time()

        process_2, ready_2 = _start_worker(
            address=address,
            task_queue=task_queue,
            storage_root=storage_root,
            config_path=config_2,
            label="worker-2",
        )
        processes.append(process_2)
        await _wait_ready(ready_2, process_2, description="worker-2 ready")
        worker_2_ready_at = time.time()

        result = await asyncio.wait_for(handle.result(), timeout=120)
        completed_at = time.time()
        history = await fault_harness.fetch_history_events(handle)
    finally:
        for process in processes:
            await _kill(process)

    assert result.status == STATUS_SUCCEEDED
    assert result.report == "Recovered after Worker replacement (experiment)."
    records = fault_harness.read_events(event_log)
    attempt_1 = fault_harness.filter_records(
        records, activity="execute_tool", step_number=0, attempt=1
    )
    attempt_2 = fault_harness.filter_records(
        records, activity="execute_tool", step_number=0, attempt=2
    )
    # The lost attempt started on worker-1 and never completed there; the
    # retried attempt ran on worker-2 with the identical Activity input.
    assert [(r.event, r.label) for r in attempt_1] == [("started", "worker-1")]
    assert [(r.event, r.label) for r in attempt_2] == [
        ("started", "worker-2"),
        ("completed", "worker-2"),
    ]
    assert attempt_1[0].data["input_json"] == attempt_2[0].data["input_json"]

    attempts = _attempt_counts(records, job.job_id)
    assert attempts == {
        "decide_next_action": 2,
        "execute_tool": 2,
        "publish_report": 1,
        "save_final_report": 1,
    }
    assert {
        record.label
        for record in fault_harness.filter_records(
            records, activity="decide_next_action", step_number=0
        )
    } == {"worker-1"}
    assert {
        record.label
        for record in fault_harness.filter_records(
            records, activity="decide_next_action", step_number=1
        )
    } == {"worker-2"}

    publication = _publication_counts(storage_root)
    assert publication["rows"] == 1
    assert publication["artifacts"] == 1
    assert publication["duplicate_logical_publications"] == 0

    summary = fault_harness.summarize_activity_history(history)
    tool_history = fault_harness.select_history_events(
        summary, activity_type="execute_tool"
    )
    assert [entry.event for entry in tool_history] == [
        "scheduled",
        "started",
        "completed",
    ]
    started_entry = tool_history[1]
    assert started_entry.attempt == 2
    assert started_entry.last_failure_timeout_type == (
        "TIMEOUT_TYPE_START_TO_CLOSE"
    )
    assert started_entry.last_failure_message == "activity StartToClose timeout"

    baseline_attempts = baseline["metrics"]["simulated_activity_attempts"]
    retry_started = attempt_2[0].timestamp
    first_attempt_started = attempt_1[0].timestamp
    return {
        "scenario": "worker_terminated_during_tool_activity",
        "simulated": True,
        "note": (
            SIMULATED_NOTE
            + " The lost attempt's external call outcome is uncertain: the"
            " simulated tool call started on worker-1 and ran again on"
            " worker-2."
        ),
        "job_id": job.job_id,
        "task_queue": task_queue,
        "status": result.status,
        "harness_approval_events_supplied": 0,
        "metrics": {
            "baseline_simulated_job_completion_seconds": baseline["metrics"][
                "simulated_job_completion_seconds"
            ],
            "restart_simulated_job_completion_seconds": round(
                completed_at - started_at, 3
            ),
            "configured_start_to_close_timeout_seconds": (
                TOOL_POLICY.start_to_close_timeout.total_seconds()
            ),
            "lost_attempt_start_to_retry_started_seconds": round(
                retry_started - first_attempt_started, 3
            ),
            "worker_down_seconds": round(worker_2_ready_at - killed_at, 3),
            "replacement_worker_ready_to_retry_started_seconds": round(
                retry_started - worker_2_ready_at, 3
            ),
            "retry_started_to_completion_seconds": round(
                completed_at - retry_started, 3
            ),
            "simulated_activity_attempts": attempts,
            "baseline_simulated_activity_attempts": baseline_attempts,
            "simulated_tool_attempts": attempts.get("execute_tool", 0),
            "additional_simulated_tool_attempts": attempts.get(
                "execute_tool", 0
            )
            - baseline_attempts.get("execute_tool", 0),
            "extra_simulated_activity_attempts": sum(attempts.values())
            - sum(baseline_attempts.values()),
            "duplicate_logical_publications": publication[
                "duplicate_logical_publications"
            ],
            "publication": publication,
        },
    }




async def run_experiment(address: str, work_dir: Path) -> dict[str, Any]:
    """Run the baseline, between-steps and during-Activity experiments."""
    client = await Client.connect(address)
    baseline = await run_baseline(client, address, work_dir)
    between = await run_between_steps(client, address, work_dir, baseline)
    during = await run_during_activity(client, address, work_dir, baseline)
    return {
        "address": address,
        "work_dir": str(work_dir),
        "simulated": True,
        "note": SIMULATED_NOTE,
        "baseline": baseline,
        "scenarios": [between, during],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--address",
        default=os.getenv("TEMPORAL_ADDRESS", "localhost:7233"),
        help=(
            "Existing Temporal Server address (default: TEMPORAL_ADDRESS or "
            "localhost:7233). No new server is started."
        ),
    )
    parser.add_argument(
        "--work-dir",
        default=None,
        help=(
            "Directory for isolated experiment storage (default: a fresh "
            "temporary directory)."
        ),
    )
    args = parser.parse_args(argv)
    work_dir = (
        Path(args.work_dir)
        if args.work_dir
        else Path(tempfile.mkdtemp(prefix="temporal-worker-restart-"))
    )
    summary = asyncio.run(run_experiment(args.address, work_dir))
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

