"""Part 1 experiment runner against the running Temporal Server.

Runs every Part 1 scenario with real Worker OS processes started from
``tests/temporal/worker_process.py`` and deterministic simulated Activities:

1. ``baseline_no_failure`` -- normal completion, no failure.
2. ``worker_terminated_between_steps`` -- Worker 1 is stopped between logical
   steps (no approval/event input); Worker 2 replays history and runs step 1.
3. ``worker_terminated_during_tool_activity`` -- Worker 1 is hard-killed during
   a slow tool Activity; the configured Start-To-Close timeout detects the lost
   attempt and Temporal retries it on Worker 2.
4. ``publication_ack_lost`` -- the publication commits to the real SQLite sink
   and the Activity acknowledgment is deliberately lost; the retry uses the
   identical idempotency key and returns the existing publication.
5. ``repeated_transient_failure_exhausted`` -- a transient tool failure repeats
   until the configured attempt bound is exhausted; terminal ``FAILED``.
6. ``permanent_error_control`` -- a permanent ``InvalidInput`` error is not
   retried; terminal ``FAILED`` after one attempt.

This script connects to the already-running Temporal Server (``--address`` /
``TEMPORAL_ADDRESS``, default ``localhost:7233``); it does **not** start another
Temporal deployment. Each run uses its own task queue and an isolated temporary
directory for ``REPORTS_DIR``/``PUBLICATIONS_DB``/``PUBLICATIONS_DIR``.

All Activities are deterministic simulated fakes: wall-clock timings are real,
but **no real LLM/API calls or token consumption are measured**. The lost
attempt's external outcome is uncertain, so the tool computation may run twice.
Raw measurements are written as JSON/CSV under ``--output-dir`` (default
``docs/measurements``) with per-run event logs and history summaries.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import dataclasses
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import fault_harness
from temporalio.client import Client

from openviking_agent.temporal.models import (
    ACTIVITY_ERROR_INVALID_INPUT,
    ACTIVITY_ERROR_STORAGE,
    ACTIVITY_ERROR_TOOL,
    STATUS_FAILED,
    STATUS_SUCCEEDED,
)
from openviking_agent.temporal.workflows import (
    DECIDE_POLICY,
    PERMANENT_ACTIVITY_ERRORS,
    PUBLISH_POLICY,
    RETRY_BACKOFF_COEFFICIENT,
    RETRY_INITIAL_INTERVAL,
    RETRY_MAX_INTERVAL,
    STORAGE_POLICY,
    TOOL_POLICY,
    AgentJobWorkflow,
    max_attempts_for_job,
)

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


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _epoch_utc(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, UTC).isoformat()


def _history_records(history: list[Any]) -> list[dict[str, Any]]:
    return [
        dataclasses.asdict(entry)
        for entry in fault_harness.summarize_activity_history(history)
    ]


def _write_history(path: Path, history: list[Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            _history_records(history), indent=2, sort_keys=True, default=str
        )
        + "\n",
        encoding="utf-8",
    )


async def _workflow_identity(handle: Any) -> dict[str, Any]:
    description = await handle.describe()
    start_time = getattr(description, "start_time", None)
    close_time = getattr(description, "close_time", None)
    status = getattr(description, "status", None)
    return {
        "workflow_id": getattr(description, "id", None),
        "run_id": getattr(description, "run_id", None),
        "start_time_utc": start_time.isoformat() if start_time else None,
        "close_time_utc": close_time.isoformat() if close_time else None,
        "workflow_status": (
            getattr(status, "name", str(status)) if status is not None else None
        ),
    }


def _retry_gaps(
    records: list[fault_harness.ActivityRecord],
    *,
    activity: str,
    step_number: int,
) -> list[float]:
    failed = {
        record.attempt: record
        for record in fault_harness.filter_records(
            records, event="failed", activity=activity, step_number=step_number
        )
    }
    started = {
        record.attempt: record
        for record in fault_harness.filter_records(
            records, event="started", activity=activity, step_number=step_number
        )
    }
    gaps: list[float] = []
    for attempt in sorted(started):
        previous = failed.get(attempt - 1)
        if previous is None:
            continue
        gaps.append(round(started[attempt].timestamp - previous.timestamp, 3))
    return gaps


def _configured_retry_delays(policy: Any) -> list[float]:
    retry = policy.retry_policy
    initial = retry.initial_interval.total_seconds()
    coefficient = retry.backoff_coefficient
    maximum = retry.maximum_interval.total_seconds()
    delays: list[float] = []
    for index in range(max(0, retry.maximum_attempts - 1)):
        delays.append(round(min(initial * (coefficient**index), maximum), 3))
    return delays


def _configured_retry_delays_all() -> dict[str, list[float]]:
    return {
        "decide_next_action": _configured_retry_delays(DECIDE_POLICY),
        "execute_tool": _configured_retry_delays(TOOL_POLICY),
        "save_draft": _configured_retry_delays(STORAGE_POLICY),
        "save_final_report": _configured_retry_delays(STORAGE_POLICY),
        "publish_report": _configured_retry_delays(PUBLISH_POLICY),
    }


def _publication_for_key(storage_root: Path, key: str) -> dict[str, Any]:
    counts = _publication_counts(storage_root)
    reports = storage_root / "reports"
    db_path = reports / "publications.db"
    rows_for_key = 0
    publication_id = None
    if db_path.is_file():
        with sqlite3.connect(db_path) as conn:
            rows_for_key = conn.execute(
                "SELECT COUNT(*) FROM publications WHERE idempotency_key = ?",
                (key,),
            ).fetchone()[0]
            row = conn.execute(
                "SELECT publication_id FROM publications WHERE idempotency_key = ?",
                (key,),
            ).fetchone()
            if row is not None:
                publication_id = row[0]
    return {
        "idempotency_key": key,
        "rows_for_key": rows_for_key,
        "publication_id": publication_id,
        **counts,
    }


def _simulated_token_usage(attempts: dict[str, int]) -> dict[str, Any]:
    return {
        "status": "not applicable (simulated; no provider call)",
        "input_tokens": None,
        "output_tokens": None,
        "total_tokens": None,
        "calls_with_usage": 0,
        "calls_without_usage": attempts.get("decide_next_action", 0),
    }


def _configuration() -> dict[str, Any]:
    return {
        "simulated": True,
        "job_defaults": {
            "tenant_id": "tenant-test",
            "question": "Who is the individual?",
            "deadline_seconds": 120.0,
            "max_steps": 16,
            "priority": 0,
            "require_approval": False,
            "document_ids": [],
        },
        "task_queue_prefix": "exp-",
        "retry_policy": {
            "initial_interval_seconds": RETRY_INITIAL_INTERVAL.total_seconds(),
            "backoff_coefficient": RETRY_BACKOFF_COEFFICIENT,
            "maximum_interval_seconds": RETRY_MAX_INTERVAL.total_seconds(),
            "maximum_attempts": {
                "decide_next_action": DECIDE_POLICY.retry_policy.maximum_attempts,
                "execute_tool": TOOL_POLICY.retry_policy.maximum_attempts,
                "save_draft": STORAGE_POLICY.retry_policy.maximum_attempts,
                "save_final_report": STORAGE_POLICY.retry_policy.maximum_attempts,
                "publish_report": PUBLISH_POLICY.retry_policy.maximum_attempts,
            },
            "non_retryable_error_types": list(PERMANENT_ACTIVITY_ERRORS),
        },
        "timeouts_seconds": {
            "decide_next_action": {
                "start_to_close": DECIDE_POLICY.start_to_close_timeout.total_seconds(),
                "schedule_to_close": DECIDE_POLICY.schedule_to_close_timeout.total_seconds(),
            },
            "execute_tool": {
                "start_to_close": TOOL_POLICY.start_to_close_timeout.total_seconds(),
                "schedule_to_close": TOOL_POLICY.schedule_to_close_timeout.total_seconds(),
            },
            "save_draft": {
                "start_to_close": STORAGE_POLICY.start_to_close_timeout.total_seconds(),
                "schedule_to_close": STORAGE_POLICY.schedule_to_close_timeout.total_seconds(),
            },
            "save_final_report": {
                "start_to_close": STORAGE_POLICY.start_to_close_timeout.total_seconds(),
                "schedule_to_close": STORAGE_POLICY.schedule_to_close_timeout.total_seconds(),
            },
            "publish_report": {
                "start_to_close": PUBLISH_POLICY.start_to_close_timeout.total_seconds(),
                "schedule_to_close": PUBLISH_POLICY.schedule_to_close_timeout.total_seconds(),
            },
        },
        "configured_retry_delays_seconds": _configured_retry_delays_all(),
        "max_attempts_for_job_at_max_steps_16": max_attempts_for_job(16),
        "token_usage": "not applicable (simulated; no provider call)",
        "monetary_cost": "not reported (pricing unknown)",
    }


def _base_record(
    *,
    run_id: str,
    scenario: str,
    job: Any,
    task_queue: str,
    result: Any,
    started_at_utc: str,
    completed_at_utc: str,
    completion_duration_seconds: float,
    workflow_identity: dict[str, Any],
    attempts: dict[str, int],
    logical_attempts: dict[str, int],
    publication: dict[str, Any],
    history: list[Any],
    raw_event_log: Path,
    raw_history: Path,
    observed_retry_gaps: list[float],
    observed_retry_timing: dict[str, Any],
    repeated_computations_cause: str,
    worker_availability_restored_at_utc: str | None = None,
    first_resumed_activity_at_utc: str | None = None,
    worker_availability_restored_to_resumed_seconds: float | None = None,
    extra_metrics: dict[str, Any] | None = None,
    notes: str = "",
) -> dict[str, Any]:
    repeated = {
        activity: max(
            0, attempts.get(activity, 0) - logical_attempts.get(activity, 0)
        )
        for activity in sorted(set(attempts) | set(logical_attempts))
    }
    record: dict[str, Any] = {
        "run_id": run_id,
        "scenario": scenario,
        "simulated": True,
        "job_id": job.job_id,
        "workflow_id": workflow_identity.get("workflow_id"),
        "workflow_run_id": workflow_identity.get("run_id"),
        "task_queue": task_queue,
        "idempotency_key": job.idempotency_key,
        "started_at_utc": started_at_utc,
        "completed_at_utc": completed_at_utc,
        "completion_duration_monotonic_seconds": round(
            completion_duration_seconds, 3
        ),
        "workflow_started_at_utc": workflow_identity.get("start_time_utc"),
        "workflow_closed_at_utc": workflow_identity.get("close_time_utc"),
        "workflow_status": workflow_identity.get("workflow_status"),
        "status": result.status,
        "terminal_reason": result.error,
        "worker_availability_restored_at_utc": worker_availability_restored_at_utc,
        "first_resumed_activity_at_utc": first_resumed_activity_at_utc,
        "worker_availability_restored_to_resumed_seconds": (
            round(worker_availability_restored_to_resumed_seconds, 3)
            if worker_availability_restored_to_resumed_seconds is not None
            else None
        ),
        "activity_attempts": attempts,
        "logical_attempts": logical_attempts,
        "repeated_computations": repeated,
        "repeated_computations_cause": repeated_computations_cause,
        "publication": publication,
        "token_usage": _simulated_token_usage(attempts),
        "monetary_cost": {"status": "not reported (pricing unknown)"},
        "configured_retry_delays_seconds": _configured_retry_delays_all(),
        "observed_retry_gaps_seconds": observed_retry_gaps,
        "observed_retry_timing": observed_retry_timing,
        "history_evidence": _history_records(history),
        "raw_event_log": str(raw_event_log),
        "raw_history": str(raw_history),
        "notes": notes,
    }
    if extra_metrics:
        record["metrics"] = extra_metrics
    return record


CSV_COLUMNS = [
    "run_id",
    "scenario",
    "simulated",
    "job_id",
    "workflow_id",
    "workflow_run_id",
    "task_queue",
    "idempotency_key",
    "status",
    "terminal_reason",
    "started_at_utc",
    "completed_at_utc",
    "completion_duration_monotonic_seconds",
    "workflow_started_at_utc",
    "workflow_closed_at_utc",
    "worker_availability_restored_at_utc",
    "first_resumed_activity_at_utc",
    "worker_availability_restored_to_resumed_seconds",
    "attempts_decide_next_action",
    "attempts_execute_tool",
    "attempts_save_draft",
    "attempts_save_final_report",
    "attempts_publish_report",
    "repeated_decide_next_action",
    "repeated_execute_tool",
    "repeated_save_final_report",
    "repeated_publish_report",
    "repeated_computations_cause",
    "publication_rows",
    "publication_rows_for_key",
    "duplicate_logical_publications",
    "publication_artifacts",
    "publication_id",
    "token_usage_status",
    "monetary_cost_status",
    "configured_retry_delays_seconds",
    "observed_retry_gaps_seconds",
    "observed_retry_timing",
    "raw_event_log",
    "raw_history",
]


def _csv_row(record: dict[str, Any]) -> dict[str, Any]:
    attempts = record.get("activity_attempts", {})
    repeated = record.get("repeated_computations", {})
    publication = record.get("publication", {})
    return {
        "run_id": record.get("run_id"),
        "scenario": record.get("scenario"),
        "simulated": record.get("simulated"),
        "job_id": record.get("job_id"),
        "workflow_id": record.get("workflow_id"),
        "workflow_run_id": record.get("workflow_run_id"),
        "task_queue": record.get("task_queue"),
        "idempotency_key": record.get("idempotency_key"),
        "status": record.get("status"),
        "terminal_reason": record.get("terminal_reason"),
        "started_at_utc": record.get("started_at_utc"),
        "completed_at_utc": record.get("completed_at_utc"),
        "completion_duration_monotonic_seconds": record.get(
            "completion_duration_monotonic_seconds"
        ),
        "workflow_started_at_utc": record.get("workflow_started_at_utc"),
        "workflow_closed_at_utc": record.get("workflow_closed_at_utc"),
        "worker_availability_restored_at_utc": record.get(
            "worker_availability_restored_at_utc"
        ),
        "first_resumed_activity_at_utc": record.get(
            "first_resumed_activity_at_utc"
        ),
        "worker_availability_restored_to_resumed_seconds": record.get(
            "worker_availability_restored_to_resumed_seconds"
        ),
        "attempts_decide_next_action": attempts.get("decide_next_action", 0),
        "attempts_execute_tool": attempts.get("execute_tool", 0),
        "attempts_save_draft": attempts.get("save_draft", 0),
        "attempts_save_final_report": attempts.get("save_final_report", 0),
        "attempts_publish_report": attempts.get("publish_report", 0),
        "repeated_decide_next_action": repeated.get("decide_next_action", 0),
        "repeated_execute_tool": repeated.get("execute_tool", 0),
        "repeated_save_final_report": repeated.get("save_final_report", 0),
        "repeated_publish_report": repeated.get("publish_report", 0),
        "repeated_computations_cause": record.get("repeated_computations_cause"),
        "publication_rows": publication.get("rows"),
        "publication_rows_for_key": publication.get("rows_for_key"),
        "duplicate_logical_publications": publication.get(
            "duplicate_logical_publications"
        ),
        "publication_artifacts": publication.get("artifacts"),
        "publication_id": publication.get("publication_id"),
        "token_usage_status": record.get("token_usage", {}).get("status"),
        "monetary_cost_status": record.get("monetary_cost", {}).get("status"),
        "configured_retry_delays_seconds": json.dumps(
            record.get("configured_retry_delays_seconds", {}), sort_keys=True
        ),
        "observed_retry_gaps_seconds": json.dumps(
            record.get("observed_retry_gaps_seconds", [])
        ),
        "observed_retry_timing": json.dumps(
            record.get("observed_retry_timing", {}), sort_keys=True
        ),
        "raw_event_log": record.get("raw_event_log"),
        "raw_history": record.get("raw_history"),
    }


def _write_csv(path: Path, records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        for record in records:
            writer.writerow(_csv_row(record))


def _write_outputs(output_dir: Path, summary: dict[str, Any]) -> dict[str, str]:
    output_dir.mkdir(parents=True, exist_ok=True)
    raw_root = output_dir / "raw"
    for record in summary["scenarios"]:
        run_id = record["run_id"]
        target_dir = raw_root / run_id
        target_dir.mkdir(parents=True, exist_ok=True)
        for name, key in (
            ("events.jsonl", "raw_event_log"),
            ("history.json", "raw_history"),
        ):
            source = Path(record[key])
            if source.is_file():
                shutil.copy2(source, target_dir / name)
            record[key] = str(target_dir / name)
    json_path = output_dir / "part1-runs.json"
    csv_path = output_dir / "part1-runs.csv"
    summary["raw_outputs"] = {
        "json": str(json_path),
        "csv": str(csv_path),
        "raw_dir": str(raw_root),
    }
    json_path.write_text(
        json.dumps(summary, indent=2, sort_keys=True, default=str) + "\n",
        encoding="utf-8",
    )
    _write_csv(csv_path, summary["scenarios"])
    return summary["raw_outputs"]


async def run_baseline(
    client: Client, address: str, work_dir: Path, *, run_id: str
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
        started_at = time.time()
        started_at_utc = _epoch_utc(started_at)
        started_monotonic = time.monotonic()
        handle = await client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        result = await asyncio.wait_for(handle.result(), timeout=60)
        completed_at = time.time()
        completed_at_utc = _epoch_utc(completed_at)
        completed_monotonic = time.monotonic()
        workflow_identity = await _workflow_identity(handle)
        history = await fault_harness.fetch_history_events(handle)
    finally:
        await _kill(process)

    assert result.status == STATUS_SUCCEEDED
    records = fault_harness.read_events(event_log)
    attempts = _attempt_counts(records, job.job_id)
    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
    assert attempts == {
        "decide_next_action": 2,
        "execute_tool": 1,
        "publish_report": 1,
        "save_final_report": 1,
    }
    assert publication["rows"] == 1
    assert publication["rows_for_key"] == 1
    assert publication["artifacts"] == 1
    assert publication["duplicate_logical_publications"] == 0
    raw_history = scenario_dir / "history.json"
    _write_history(raw_history, history)
    duration = completed_monotonic - started_monotonic
    return _base_record(
        run_id=run_id,
        scenario="baseline_no_failure",
        job=job,
        task_queue=task_queue,
        result=result,
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        completion_duration_seconds=duration,
        workflow_identity=workflow_identity,
        attempts=attempts,
        logical_attempts={
            "decide_next_action": 2,
            "execute_tool": 1,
            "save_final_report": 1,
            "publish_report": 1,
        },
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=raw_history,
        observed_retry_gaps=[],
        observed_retry_timing={"note": "no retries"},
        repeated_computations_cause="none",
        extra_metrics={
            "simulated_job_completion_seconds": round(duration, 3),
            "simulated_activity_attempts": attempts,
            "simulated_tool_attempts": attempts.get("execute_tool", 0),
            "publication": publication,
        },
        notes=SIMULATED_NOTE,
    )


async def run_between_steps(
    client: Client,
    address: str,
    work_dir: Path,
    baseline: dict[str, Any],
    *,
    run_id: str,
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
        started_at_utc = _epoch_utc(started_at)
        started_monotonic = time.monotonic()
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
        completed_at_utc = _epoch_utc(completed_at)
        completed_monotonic = time.monotonic()
        workflow_identity = await _workflow_identity(handle)
        history = await fault_harness.fetch_history_events(handle)
    finally:
        for process in processes:
            await _kill(process)

    assert result.status == STATUS_SUCCEEDED
    assert result.report == "Between-steps answer (experiment)."
    records = fault_harness.read_events(event_log)
    attempts = _attempt_counts(records, job.job_id)
    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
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
    assert publication["rows_for_key"] == 1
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
    baseline_attempts = baseline["activity_attempts"]
    worker_2_ready_events = fault_harness.filter_records(
        records, event="worker_ready", label="worker-2"
    )
    worker_2_ready_event_ts = (
        worker_2_ready_events[0].timestamp
        if worker_2_ready_events
        else worker_2_ready_at
    )
    first_resumed_ts = step_1_started[0].timestamp
    duration = completed_monotonic - started_monotonic
    raw_history = scenario_dir / "history.json"
    _write_history(raw_history, history)
    return _base_record(
        run_id=run_id,
        scenario="worker_terminated_between_steps",
        job=job,
        task_queue=task_queue,
        result=result,
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        completion_duration_seconds=duration,
        workflow_identity=workflow_identity,
        attempts=attempts,
        logical_attempts={
            "decide_next_action": 2,
            "execute_tool": 1,
            "save_final_report": 1,
            "publish_report": 1,
        },
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=raw_history,
        observed_retry_gaps=[],
        observed_retry_timing={
            "note": "no retries; Worker restart recovery only"
        },
        repeated_computations_cause="recovery",
        worker_availability_restored_at_utc=_epoch_utc(worker_2_ready_event_ts),
        first_resumed_activity_at_utc=_epoch_utc(first_resumed_ts),
        worker_availability_restored_to_resumed_seconds=(
            first_resumed_ts - worker_2_ready_event_ts
        ),
        extra_metrics={
            "baseline_simulated_job_completion_seconds": baseline[
                "completion_duration_monotonic_seconds"
            ],
            "restart_simulated_job_completion_seconds": round(duration, 3),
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
                first_resumed_ts - worker_2_ready_at, 3
            ),
            "step_0_recorded_to_step_1_started_seconds": round(
                first_resumed_ts - step_0_recorded_at, 3
            ),
            "simulated_activity_attempts": attempts,
            "baseline_simulated_activity_attempts": baseline_attempts,
            "extra_simulated_activity_attempts": sum(attempts.values())
            - sum(baseline_attempts.values()),
            "step_0_attempts_after_restart": len(step_0_after_restart),
            "harness_approval_events_supplied": 0,
            "duplicate_logical_publications": publication[
                "duplicate_logical_publications"
            ],
            "publication": publication,
        },
        notes=(
            SIMULATED_NOTE
            + " No approval response, update, signal or manual state change is"
            " used; Worker 2 resumes the existing Workflow by polling the same"
            " task queue."
        ),
    )


async def run_during_activity(
    client: Client,
    address: str,
    work_dir: Path,
    baseline: dict[str, Any],
    *,
    run_id: str,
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
        started_at_utc = _epoch_utc(started_at)
        started_monotonic = time.monotonic()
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
        completed_at_utc = _epoch_utc(completed_at)
        completed_monotonic = time.monotonic()
        workflow_identity = await _workflow_identity(handle)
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

    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
    assert publication["rows"] == 1
    assert publication["rows_for_key"] == 1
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

    baseline_attempts = baseline["activity_attempts"]
    retry_started = attempt_2[0].timestamp
    first_attempt_started = attempt_1[0].timestamp
    worker_2_ready_events = fault_harness.filter_records(
        records, event="worker_ready", label="worker-2"
    )
    worker_2_ready_event_ts = (
        worker_2_ready_events[0].timestamp
        if worker_2_ready_events
        else worker_2_ready_at
    )
    duration = completed_monotonic - started_monotonic
    raw_history = scenario_dir / "history.json"
    _write_history(raw_history, history)
    return _base_record(
        run_id=run_id,
        scenario="worker_terminated_during_tool_activity",
        job=job,
        task_queue=task_queue,
        result=result,
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        completion_duration_seconds=duration,
        workflow_identity=workflow_identity,
        attempts=attempts,
        logical_attempts={
            "decide_next_action": 2,
            "execute_tool": 1,
            "save_final_report": 1,
            "publish_report": 1,
        },
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=raw_history,
        observed_retry_gaps=[],
        observed_retry_timing={
            "activity": "execute_tool",
            "lost_attempt_start_to_retry_started_seconds": round(
                retry_started - first_attempt_started, 3
            ),
            "configured_start_to_close_timeout_seconds": (
                TOOL_POLICY.start_to_close_timeout.total_seconds()
            ),
            "configured_initial_backoff_seconds": (
                RETRY_INITIAL_INTERVAL.total_seconds()
            ),
            "expected_detection_plus_backoff_seconds": (
                TOOL_POLICY.start_to_close_timeout.total_seconds()
                + RETRY_INITIAL_INTERVAL.total_seconds()
            ),
            "note": (
                "The lost attempt was hard-killed; no failure event was"
                " recorded. The retry started after the configured"
                " Start-To-Close timeout plus the initial retry backoff."
            ),
        },
        repeated_computations_cause="recovery",
        worker_availability_restored_at_utc=_epoch_utc(worker_2_ready_event_ts),
        first_resumed_activity_at_utc=_epoch_utc(retry_started),
        worker_availability_restored_to_resumed_seconds=(
            retry_started - worker_2_ready_event_ts
        ),
        extra_metrics={
            "baseline_simulated_job_completion_seconds": baseline[
                "completion_duration_monotonic_seconds"
            ],
            "restart_simulated_job_completion_seconds": round(duration, 3),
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
            "harness_approval_events_supplied": 0,
            "duplicate_logical_publications": publication[
                "duplicate_logical_publications"
            ],
            "publication": publication,
        },
        notes=(
            SIMULATED_NOTE
            + " The lost attempt's external call outcome is uncertain: the"
            " simulated tool call started on worker-1 and ran again on"
            " worker-2."
        ),
    )


async def run_publication_ack_lost(
    client: Client,
    address: str,
    work_dir: Path,
    baseline: dict[str, Any],
    *,
    run_id: str,
) -> dict[str, Any]:
    """Publication commits, the Activity ack is lost, retry uses the same key."""
    scenario_dir = work_dir / "publication_ack_lost"
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-lost-ack")
    job = fault_harness.make_job()
    key = f"{job.job_id}:publish:final"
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
                report="Lost-acknowledgment answer (experiment).",
            ),
        ]
    )
    harness = fault_harness.Harness(
        scripts=scripts,
        plan=fault_harness.FaultPlan(
            (
                fault_harness.FaultRule(
                    activity="publish_report",
                    action=fault_harness.FAULT_COMMIT_THEN_FAIL,
                    attempt=1,
                    error_type=ACTIVITY_ERROR_STORAGE,
                    message="publication committed but acknowledgment lost",
                    retryable=True,
                ),
            )
        ),
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    config = fault_harness.write_harness_config(
        scenario_dir / "worker-1.json", harness
    )
    process, ready_file = _start_worker(
        address=address,
        task_queue=task_queue,
        storage_root=storage_root,
        config_path=config,
        label="worker-1",
    )
    try:
        await _wait_ready(ready_file, process, description="lost-ack worker ready")
        started_at = time.time()
        started_at_utc = _epoch_utc(started_at)
        started_monotonic = time.monotonic()
        handle = await client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        result = await asyncio.wait_for(handle.result(), timeout=60)
        completed_at = time.time()
        completed_at_utc = _epoch_utc(completed_at)
        completed_monotonic = time.monotonic()
        workflow_identity = await _workflow_identity(handle)
        history = await fault_harness.fetch_history_events(handle)
    finally:
        await _kill(process)

    assert result.status == STATUS_SUCCEEDED
    assert result.report == "Lost-acknowledgment answer (experiment)."
    assert result.publication is not None
    assert result.publication.duplicate is True
    assert result.publication.idempotency_key == key
    records = fault_harness.read_events(event_log)
    attempts = _attempt_counts(records, job.job_id)
    assert attempts == {
        "decide_next_action": 2,
        "execute_tool": 1,
        "publish_report": 2,
        "save_final_report": 1,
    }
    started = fault_harness.filter_records(
        records, event="started", activity="publish_report"
    )
    assert [record.attempt for record in started] == [1, 2]
    assert started[0].data["input_json"] == started[1].data["input_json"]
    assert {record.data["idempotency_key"] for record in started} == {key}
    committed = fault_harness.filter_records(
        records, event="committed", activity="publish_report"
    )
    assert [record.data["duplicate"] for record in committed] == [False, True]
    publication_id = committed[0].data["publication_id"]
    assert committed[1].data["publication_id"] == publication_id
    failed = fault_harness.filter_records(
        records, event="failed", activity="publish_report"
    )
    assert len(failed) == 1
    assert failed[0].attempt == 1
    assert failed[0].data["error_type"] == ACTIVITY_ERROR_STORAGE
    assert failed[0].data["retryable"] is True
    publication = _publication_for_key(storage_root, key)
    assert publication["rows"] == 1
    assert publication["rows_for_key"] == 1
    assert publication["artifacts"] == 1
    assert publication["duplicate_logical_publications"] == 0
    assert publication["publication_id"] == publication_id
    summary = fault_harness.summarize_activity_history(history)
    publish_events = fault_harness.select_history_events(
        summary, activity_type="publish_report"
    )
    assert [entry.event for entry in publish_events] == [
        "scheduled",
        "started",
        "completed",
    ]
    assert publish_events[1].attempt == 2
    assert publish_events[1].last_failure_type == ACTIVITY_ERROR_STORAGE
    assert publish_events[1].last_failure_message == (
        "publication committed but acknowledgment lost"
    )
    gaps = _retry_gaps(records, activity="publish_report", step_number=1)
    assert len(gaps) == 1
    assert 0.8 <= gaps[0] <= 4.0
    raw_history = scenario_dir / "history.json"
    _write_history(raw_history, history)
    duration = completed_monotonic - started_monotonic
    return _base_record(
        run_id=run_id,
        scenario="publication_ack_lost",
        job=job,
        task_queue=task_queue,
        result=result,
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        completion_duration_seconds=duration,
        workflow_identity=workflow_identity,
        attempts=attempts,
        logical_attempts={
            "decide_next_action": 2,
            "execute_tool": 1,
            "save_final_report": 1,
            "publish_report": 1,
        },
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=raw_history,
        observed_retry_gaps=gaps,
        observed_retry_timing={
            "activity": "publish_report",
            "attempts": [1, 2],
            "note": (
                "Attempt 1 committed to SQLite and then failed before returning"
                " the Activity result; attempt 2 used the identical"
                " PublishInput/idempotency key and returned duplicate=True."
            ),
        },
        repeated_computations_cause="lost_acknowledgment",
        extra_metrics={
            "baseline_simulated_job_completion_seconds": baseline[
                "completion_duration_monotonic_seconds"
            ],
            "restart_simulated_job_completion_seconds": round(duration, 3),
            "publish_attempts": [record.attempt for record in started],
            "commit_duplicate_flags": [
                record.data["duplicate"] for record in committed
            ],
            "publication_id": publication_id,
            "retry_gaps_seconds": gaps,
            "duplicate_logical_publications": publication[
                "duplicate_logical_publications"
            ],
            "publication": publication,
        },
        notes=(
            SIMULATED_NOTE
            + " The publication Activity committed to the real SQLite sink and"
            " then failed before returning; the retry used the same"
            " idempotency key and did not create a second logical publication."
        ),
    )


async def run_repeated_transient_failure(
    client: Client,
    address: str,
    work_dir: Path,
    baseline: dict[str, Any],
    *,
    run_id: str,
) -> dict[str, Any]:
    """Transient tool failures repeat until the attempt bound is exhausted."""
    scenario_dir = work_dir / "repeated_transient_failure"
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-retry-exhaust")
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
                report="Should not be reached.",
            ),
        ]
    )
    harness = fault_harness.Harness(
        scripts=scripts,
        plan=fault_harness.FaultPlan(
            (
                fault_harness.FaultRule(
                    activity="execute_tool",
                    action=fault_harness.FAULT_ERROR,
                    step_number=0,
                    error_type=ACTIVITY_ERROR_TOOL,
                    message="tool backend unavailable",
                    retryable=True,
                ),
            )
        ),
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    config = fault_harness.write_harness_config(
        scenario_dir / "worker-1.json", harness
    )
    process, ready_file = _start_worker(
        address=address,
        task_queue=task_queue,
        storage_root=storage_root,
        config_path=config,
        label="worker-1",
    )
    try:
        await _wait_ready(
            ready_file, process, description="retry-exhaust worker ready"
        )
        started_at = time.time()
        started_at_utc = _epoch_utc(started_at)
        started_monotonic = time.monotonic()
        handle = await client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        result = await asyncio.wait_for(handle.result(), timeout=60)
        completed_at = time.time()
        completed_at_utc = _epoch_utc(completed_at)
        completed_monotonic = time.monotonic()
        workflow_identity = await _workflow_identity(handle)
        history = await fault_harness.fetch_history_events(handle)
    finally:
        await _kill(process)

    maximum_attempts = TOOL_POLICY.retry_policy.maximum_attempts
    assert maximum_attempts == 3
    expected_error = (
        "activity_failed:execute_tool:ToolError: tool backend unavailable"
    )
    assert result.status == STATUS_FAILED
    assert result.error == expected_error
    assert result.publication is None
    assert result.steps_completed == 0
    records = fault_harness.read_events(event_log)
    attempts = _attempt_counts(records, job.job_id)
    assert attempts == {"decide_next_action": 1, "execute_tool": 3}
    assert (
        fault_harness.attempt_numbers(
            records, activity="execute_tool", step_number=0
        )
        == [1, 2, 3]
    )
    failed = fault_harness.filter_records(
        records, event="failed", activity="execute_tool", step_number=0
    )
    assert [record.attempt for record in failed] == [1, 2, 3]
    gaps = _retry_gaps(records, activity="execute_tool", step_number=0)
    assert len(gaps) == 2
    assert 0.8 <= gaps[0] <= 4.0
    assert 1.6 <= gaps[1] <= 6.0
    assert gaps[1] > gaps[0]
    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
    assert publication["rows"] == 0
    assert publication["artifacts"] == 0
    summary = fault_harness.summarize_activity_history(history)
    tool_history = fault_harness.select_history_events(
        summary, activity_type="execute_tool"
    )
    assert [entry.event for entry in tool_history] == [
        "scheduled",
        "started",
        "failed",
    ]
    assert tool_history[1].attempt == maximum_attempts
    assert tool_history[1].last_failure_type == ACTIVITY_ERROR_TOOL
    assert tool_history[1].last_failure_message == "tool backend unavailable"
    assert tool_history[2].failure_type == ACTIVITY_ERROR_TOOL
    assert tool_history[2].failure_message == "tool backend unavailable"
    assert tool_history[2].retry_state == "RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED"
    raw_history = scenario_dir / "history.json"
    _write_history(raw_history, history)
    duration = completed_monotonic - started_monotonic
    return _base_record(
        run_id=run_id,
        scenario="repeated_transient_failure_exhausted",
        job=job,
        task_queue=task_queue,
        result=result,
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        completion_duration_seconds=duration,
        workflow_identity=workflow_identity,
        attempts=attempts,
        logical_attempts={"decide_next_action": 1, "execute_tool": 1},
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=raw_history,
        observed_retry_gaps=gaps,
        observed_retry_timing={
            "activity": "execute_tool",
            "attempts": [1, 2, 3],
            "terminal_retry_state": "RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED",
            "note": (
                "Transient ToolError failed every attempt; the configured"
                " maximum_attempts=3 bound was reached and the job ended"
                " terminal FAILED."
            ),
        },
        repeated_computations_cause="transient_retries",
        extra_metrics={
            "baseline_simulated_job_completion_seconds": baseline[
                "completion_duration_monotonic_seconds"
            ],
            "restart_simulated_job_completion_seconds": round(duration, 3),
            "maximum_attempts": maximum_attempts,
            "retry_gaps_seconds": gaps,
            "terminal_retry_state": "RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED",
            "terminal_reason": result.error,
            "publication": publication,
        },
        notes=(
            SIMULATED_NOTE
            + " The repeated tool attempts are caused by the injected transient"
            " failures and bounded retry policy, not by Worker recovery."
        ),
    )


async def run_permanent_error_control(
    client: Client,
    address: str,
    work_dir: Path,
    baseline: dict[str, Any],
    *,
    run_id: str,
) -> dict[str, Any]:
    """A permanent InvalidInput error is not retried."""
    scenario_dir = work_dir / "permanent_error_control"
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-permanent-error")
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
                report="Should not be reached.",
            ),
        ]
    )
    harness = fault_harness.Harness(
        scripts=scripts,
        plan=fault_harness.FaultPlan(
            (
                fault_harness.FaultRule(
                    activity="execute_tool",
                    action=fault_harness.FAULT_ERROR,
                    step_number=0,
                    error_type=ACTIVITY_ERROR_INVALID_INPUT,
                    message="Unknown tool: not_a_tool",
                    retryable=False,
                ),
            )
        ),
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    config = fault_harness.write_harness_config(
        scenario_dir / "worker-1.json", harness
    )
    process, ready_file = _start_worker(
        address=address,
        task_queue=task_queue,
        storage_root=storage_root,
        config_path=config,
        label="worker-1",
    )
    try:
        await _wait_ready(
            ready_file, process, description="permanent-error worker ready"
        )
        started_at = time.time()
        started_at_utc = _epoch_utc(started_at)
        started_monotonic = time.monotonic()
        handle = await client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        result = await asyncio.wait_for(handle.result(), timeout=30)
        completed_at = time.time()
        completed_at_utc = _epoch_utc(completed_at)
        completed_monotonic = time.monotonic()
        workflow_identity = await _workflow_identity(handle)
        history = await fault_harness.fetch_history_events(handle)
    finally:
        await _kill(process)

    expected_error = (
        "activity_failed:execute_tool:InvalidInput: Unknown tool: not_a_tool"
    )
    assert result.status == STATUS_FAILED
    assert result.error == expected_error
    assert result.publication is None
    assert result.steps_completed == 0
    records = fault_harness.read_events(event_log)
    attempts = _attempt_counts(records, job.job_id)
    assert attempts == {"decide_next_action": 1, "execute_tool": 1}
    assert (
        fault_harness.attempt_numbers(
            records, activity="execute_tool", step_number=0
        )
        == [1]
    )
    failed = fault_harness.filter_records(
        records, event="failed", activity="execute_tool", step_number=0
    )
    assert len(failed) == 1
    assert failed[0].attempt == 1
    assert failed[0].data["error_type"] == ACTIVITY_ERROR_INVALID_INPUT
    assert failed[0].data["retryable"] is False
    gaps = _retry_gaps(records, activity="execute_tool", step_number=0)
    assert gaps == []
    duration = completed_monotonic - started_monotonic
    assert duration < 3.0
    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
    assert publication["rows"] == 0
    assert publication["artifacts"] == 0
    summary = fault_harness.summarize_activity_history(history)
    tool_history = fault_harness.select_history_events(
        summary, activity_type="execute_tool"
    )
    assert [entry.event for entry in tool_history] == [
        "scheduled",
        "started",
        "failed",
    ]
    assert tool_history[1].attempt == 1
    assert tool_history[2].failure_type == ACTIVITY_ERROR_INVALID_INPUT
    assert tool_history[2].failure_message == "Unknown tool: not_a_tool"
    assert tool_history[2].retry_state == "RETRY_STATE_NON_RETRYABLE_FAILURE"
    raw_history = scenario_dir / "history.json"
    _write_history(raw_history, history)
    return _base_record(
        run_id=run_id,
        scenario="permanent_error_control",
        job=job,
        task_queue=task_queue,
        result=result,
        started_at_utc=started_at_utc,
        completed_at_utc=completed_at_utc,
        completion_duration_seconds=duration,
        workflow_identity=workflow_identity,
        attempts=attempts,
        logical_attempts={"decide_next_action": 1, "execute_tool": 1},
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=raw_history,
        observed_retry_gaps=[],
        observed_retry_timing={
            "activity": "execute_tool",
            "attempts": [1],
            "terminal_retry_state": "RETRY_STATE_NON_RETRYABLE_FAILURE",
            "note": "permanent InvalidInput error; no retry was attempted",
        },
        repeated_computations_cause="none",
        extra_metrics={
            "baseline_simulated_job_completion_seconds": baseline[
                "completion_duration_monotonic_seconds"
            ],
            "restart_simulated_job_completion_seconds": round(duration, 3),
            "retry_gaps_seconds": gaps,
            "terminal_retry_state": "RETRY_STATE_NON_RETRYABLE_FAILURE",
            "terminal_reason": result.error,
            "publication": publication,
        },
        notes=(
            SIMULATED_NOTE
            + " The permanent InvalidInput error ended the Activity after one"
            " attempt with no retry backoff."
        ),
    )


async def run_experiment(
    address: str, work_dir: Path, *, experiment_run_id: str
) -> dict[str, Any]:
    """Run every Part 1 scenario with deterministic simulated Activities."""
    client = await Client.connect(address)
    baseline = await run_baseline(
        client, address, work_dir, run_id=f"{experiment_run_id}-baseline"
    )
    between = await run_between_steps(
        client,
        address,
        work_dir,
        baseline,
        run_id=f"{experiment_run_id}-between-steps",
    )
    during = await run_during_activity(
        client,
        address,
        work_dir,
        baseline,
        run_id=f"{experiment_run_id}-during-activity",
    )
    lost_ack = await run_publication_ack_lost(
        client,
        address,
        work_dir,
        baseline,
        run_id=f"{experiment_run_id}-lost-ack",
    )
    retry_exhaust = await run_repeated_transient_failure(
        client,
        address,
        work_dir,
        baseline,
        run_id=f"{experiment_run_id}-retry-exhaust",
    )
    permanent = await run_permanent_error_control(
        client,
        address,
        work_dir,
        baseline,
        run_id=f"{experiment_run_id}-permanent-error",
    )
    return {
        "experiment_run_id": experiment_run_id,
        "generated_at_utc": _utc_now(),
        "address": address,
        "work_dir": str(work_dir),
        "simulated": True,
        "note": SIMULATED_NOTE,
        "configuration": _configuration(),
        "scenarios": [
            baseline,
            between,
            during,
            lost_ack,
            retry_exhaust,
            permanent,
        ],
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
    parser.add_argument(
        "--output-dir",
        default="docs/measurements",
        help=(
            "Directory for raw JSON/CSV measurements and per-run event/history"
            " files (default: docs/measurements)."
        ),
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help=(
            "Experiment run id recorded in every scenario (default: "
            "part1-<UTC timestamp>-<short uuid>)."
        ),
    )
    args = parser.parse_args(argv)
    work_dir = (
        Path(args.work_dir)
        if args.work_dir
        else Path(tempfile.mkdtemp(prefix="temporal-worker-restart-"))
    )
    experiment_run_id = args.run_id or (
        f"part1-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-"
        f"{uuid.uuid4().hex[:6]}"
    )
    summary = asyncio.run(
        run_experiment(
            args.address, work_dir, experiment_run_id=experiment_run_id
        )
    )
    _write_outputs(Path(args.output_dir), summary)
    print(json.dumps(summary, indent=2, sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

