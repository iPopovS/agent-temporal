"""Reusable harness for deterministic Temporal recovery experiments.

The harness starts a real simulator worker subprocess, starts a real
``AgentJobWorkflow`` through the Temporal client, optionally kills and restarts
the worker at a configured trigger, waits for the Workflow result, and computes
raw recovery measurements from the simulator JSONL log, Workflow history, and
the SQLite publication store.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import os
import sqlite3
import sys
import tempfile
import time
import uuid
from collections import defaultdict
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from temporalio.client import Client

from .models import JobInput, JobResult
from .workflows import AgentJobWorkflow

REPO_ROOT = Path(__file__).resolve().parents[3]
SRC_ROOT = Path(__file__).resolve().parents[2]


async def _taskkill(pid: int) -> None:
    """Kill a Windows process tree without blocking the event loop."""
    try:
        proc = await asyncio.create_subprocess_exec(
            "taskkill",
            "/PID",
            str(pid),
            "/T",
            "/F",
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await proc.wait()
    except OSError:
        pass


@dataclass
class Scenario:
    """One recovery experiment scenario."""

    name: str
    config: dict[str, Any]
    job: JobInput
    kill_trigger: Callable[[dict[str, Any]], bool] | None = None
    kill_trigger_file_name: str | None = None
    restart: bool = False
    timeout_seconds: float = 60.0
    task_timeout_seconds: float | None = None
    capture_history_at_kill: bool = False
    history_validator: Callable[[list[dict[str, Any]]], None] | None = None
    kill_point: str | None = None
    kill_landed_during: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class SimWorker:
    """Handle to one simulator worker subprocess."""

    proc: asyncio.subprocess.Process
    pid: int
    ready_file: Path
    stdout_path: Path
    stderr_path: Path
    ready_monotonic: float
    ready_timestamp: str
    ready_payload: dict[str, Any]

    async def kill(self) -> None:
        if os.name == "nt":
            # On Windows the venv python.exe can be a launcher that spawns the
            # real worker process, so kill both the launcher and the worker
            # process tree reported in the ready file.
            for pid in {self.pid, self.proc.pid}:
                await _taskkill(pid)
            if self.proc.returncode is None:
                try:
                    self.proc.kill()
                except ProcessLookupError:
                    pass
            await self.proc.wait()
            return
        if self.proc.returncode is None:
            self.proc.kill()
            await self.proc.wait()

    async def stop(self) -> None:
        if os.name == "nt":
            await self.kill()
            return
        if self.proc.returncode is not None:
            return
        self.proc.terminate()
        try:
            await asyncio.wait_for(self.proc.wait(), timeout=5.0)
        except TimeoutError:
            self.proc.kill()
            await self.proc.wait()

    def stderr_text(self) -> str:
        try:
            return self.stderr_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return ""


def make_job(
    *,
    job_id: str | None = None,
    tenant_id: str = "tenant-recovery",
    deadline_seconds: float = 120.0,
    max_steps: int = 16,
    question: str = "Who is the individual?",
    document_ids: list[str] | None = None,
    require_approval: bool = False,
    decide_timeout_seconds: float | None = 2.0,
    tool_timeout_seconds: float | None = 2.0,
    storage_timeout_seconds: float | None = 2.0,
) -> JobInput:
    """Build a JobInput with short deterministic timeout overrides."""
    now = datetime.now(UTC)
    job_id = job_id or f"job-{uuid.uuid4()}"
    return JobInput(
        job_id=job_id,
        tenant_id=tenant_id,
        created_at=now,
        deadline_at=now + timedelta(seconds=deadline_seconds),
        priority=0,
        idempotency_key=f"{tenant_id}:{job_id}",
        document_ids=list(document_ids or []),
        question=question,
        require_approval=require_approval,
        max_steps=max_steps,
        decide_timeout_seconds=decide_timeout_seconds,
        tool_timeout_seconds=tool_timeout_seconds,
        storage_timeout_seconds=storage_timeout_seconds,
    )


def _job_to_dict(job: JobInput) -> dict[str, Any]:
    return {
        "job_id": job.job_id,
        "tenant_id": job.tenant_id,
        "created_at": job.created_at.isoformat(),
        "deadline_at": job.deadline_at.isoformat(),
        "priority": job.priority,
        "idempotency_key": job.idempotency_key,
        "document_ids": list(job.document_ids),
        "question": job.question,
        "require_approval": job.require_approval,
        "max_steps": job.max_steps,
        "decide_timeout_seconds": job.decide_timeout_seconds,
        "tool_timeout_seconds": job.tool_timeout_seconds,
        "storage_timeout_seconds": job.storage_timeout_seconds,
    }


def _write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    os.replace(tmp, path)


def read_sim_log(path: Path) -> list[dict[str, Any]]:
    """Read all valid JSONL records from the simulator log."""
    if not path.exists():
        return []
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return []
    entries: list[dict[str, Any]] = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(entry, dict):
            entries.append(entry)
    return entries


async def wait_for_log_entry(
    log_path: Path,
    predicate: Callable[[dict[str, Any]], bool],
    *,
    timeout: float,
    worker: SimWorker | None = None,
    poll_interval: float = 0.05,
) -> dict[str, Any]:
    """Wait until a simulator log entry matches ``predicate``."""
    deadline = time.monotonic() + timeout
    while True:
        entries = read_sim_log(log_path)
        for entry in entries:
            if predicate(entry):
                return entry
        if worker is not None and worker.proc.returncode is not None:
            raise RuntimeError(
                "sim worker exited before trigger "
                f"(code={worker.proc.returncode}): {worker.stderr_text()}"
            )
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"timed out waiting for simulator log trigger; entries={entries}"
            )
        await asyncio.sleep(poll_interval)


async def wait_for_file(
    path: Path,
    *,
    timeout: float,
    worker: SimWorker | None = None,
    poll_interval: float = 0.05,
) -> dict[str, Any]:
    """Wait until a JSON marker file exists and parses."""
    deadline = time.monotonic() + timeout
    while True:
        if path.exists():
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                payload = None
            if isinstance(payload, dict):
                return payload
        if worker is not None and worker.proc.returncode is not None:
            raise RuntimeError(
                "sim worker exited before trigger file "
                f"(code={worker.proc.returncode}): {worker.stderr_text()}"
            )
        if time.monotonic() >= deadline:
            raise TimeoutError(f"timed out waiting for trigger file {path}")
        await asyncio.sleep(poll_interval)


def count_publication_rows(
    db_path: Path, idempotency_key: str | None = None
) -> tuple[int, int]:
    """Return ``(total_rows, rows_for_key)`` from the publication SQLite DB."""
    if not db_path.exists():
        return 0, 0
    try:
        with closing(sqlite3.connect(db_path, timeout=30)) as conn:
            total = int(conn.execute("SELECT COUNT(*) FROM publications").fetchone()[0])
            if idempotency_key is None:
                key_count = total
            else:
                key_count = int(
                    conn.execute(
                        "SELECT COUNT(*) FROM publications WHERE idempotency_key = ?",
                        (idempotency_key,),
                    ).fetchone()[0]
                )
            return total, key_count
    except sqlite3.Error:
        return 0, 0


def summarize_history(events: Any) -> list[dict[str, Any]]:
    """Summarize the Workflow history events relevant to recovery checks."""
    scheduled: dict[int, str] = {}
    summary: list[dict[str, Any]] = []
    for event in events:
        event_id = int(event.event_id)
        if event.HasField("activity_task_scheduled_event_attributes"):
            attrs = event.activity_task_scheduled_event_attributes
            activity_name = attrs.activity_type.name
            scheduled[event_id] = activity_name
            summary.append(
                {
                    "event_id": event_id,
                    "type": "ActivityTaskScheduled",
                    "activity": activity_name,
                }
            )
        elif event.HasField("activity_task_started_event_attributes"):
            attrs = event.activity_task_started_event_attributes
            summary.append(
                {
                    "event_id": event_id,
                    "type": "ActivityTaskStarted",
                    "activity": scheduled.get(int(attrs.scheduled_event_id)),
                    "attempt": int(attrs.attempt),
                }
            )
        elif event.HasField("activity_task_completed_event_attributes"):
            attrs = event.activity_task_completed_event_attributes
            summary.append(
                {
                    "event_id": event_id,
                    "type": "ActivityTaskCompleted",
                    "activity": scheduled.get(int(attrs.scheduled_event_id)),
                }
            )
        elif event.HasField("activity_task_failed_event_attributes"):
            attrs = event.activity_task_failed_event_attributes
            summary.append(
                {
                    "event_id": event_id,
                    "type": "ActivityTaskFailed",
                    "activity": scheduled.get(int(attrs.scheduled_event_id)),
                }
            )
        elif event.HasField("activity_task_timed_out_event_attributes"):
            attrs = event.activity_task_timed_out_event_attributes
            summary.append(
                {
                    "event_id": event_id,
                    "type": "ActivityTaskTimedOut",
                    "activity": scheduled.get(int(attrs.scheduled_event_id)),
                }
            )
        elif event.HasField("workflow_task_scheduled_event_attributes"):
            summary.append({"event_id": event_id, "type": "WorkflowTaskScheduled"})
        elif event.HasField("workflow_task_started_event_attributes"):
            summary.append({"event_id": event_id, "type": "WorkflowTaskStarted"})
        elif event.HasField("workflow_task_completed_event_attributes"):
            summary.append({"event_id": event_id, "type": "WorkflowTaskCompleted"})
        elif event.HasField("workflow_task_timed_out_event_attributes"):
            summary.append({"event_id": event_id, "type": "WorkflowTaskTimedOut"})
        elif event.HasField("workflow_task_failed_event_attributes"):
            summary.append({"event_id": event_id, "type": "WorkflowTaskFailed"})
        elif event.HasField("workflow_execution_started_event_attributes"):
            summary.append({"event_id": event_id, "type": "WorkflowExecutionStarted"})
        elif event.HasField("workflow_execution_completed_event_attributes"):
            summary.append({"event_id": event_id, "type": "WorkflowExecutionCompleted"})
        elif event.HasField("workflow_execution_failed_event_attributes"):
            summary.append({"event_id": event_id, "type": "WorkflowExecutionFailed"})
        elif event.HasField("workflow_execution_terminated_event_attributes"):
            summary.append(
                {"event_id": event_id, "type": "WorkflowExecutionTerminated"}
            )
    return summary


async def fetch_history_summary(handle: Any) -> list[dict[str, Any]]:
    history = await handle.fetch_history()
    return summarize_history(history.events)


def validate_between_steps_history(summary: list[dict[str, Any]]) -> None:
    """Assert the strict boundary: previous Activity completed, next not started."""
    tool_completed = [
        entry
        for entry in summary
        if entry["type"] == "ActivityTaskCompleted"
        and entry.get("activity") == "execute_tool"
    ]
    if not tool_completed:
        raise AssertionError(
            "expected execute_tool ActivityTaskCompleted at kill point"
        )
    tool_completed_id = int(tool_completed[-1]["event_id"])
    next_scheduled = [
        entry
        for entry in summary
        if entry["type"] == "ActivityTaskScheduled"
        and entry.get("activity") == "decide_next_action"
        and int(entry["event_id"]) > tool_completed_id
    ]
    next_started = [
        entry
        for entry in summary
        if entry["type"] == "ActivityTaskStarted"
        and entry.get("activity") == "decide_next_action"
        and int(entry["event_id"]) > tool_completed_id
    ]
    workflow_completed = [
        entry
        for entry in summary
        if entry["type"] == "WorkflowTaskCompleted"
        and int(entry["event_id"]) > tool_completed_id
    ]
    pending_workflow_task = [
        entry
        for entry in summary
        if entry["type"] in {"WorkflowTaskStarted", "WorkflowTaskScheduled"}
        and int(entry["event_id"]) > tool_completed_id
    ]
    if next_scheduled:
        raise AssertionError(
            f"next Activity was scheduled before kill: {next_scheduled}"
        )
    if next_started:
        raise AssertionError(f"next Activity was started before kill: {next_started}")
    if workflow_completed:
        raise AssertionError(
            f"workflow task completed before kill: {workflow_completed}"
        )
    if not pending_workflow_task:
        raise AssertionError(
            "expected a pending workflow task after ActivityTaskCompleted"
        )


def validate_next_activity_gated_history(summary: list[dict[str, Any]]) -> None:
    """Assert the gate-based boundary: next Activity has been scheduled.

    Temporal may not record ``ActivityTaskStarted`` until the Activity
    completes or heartbeats, so the simulator log's ``gated`` entry is the
    evidence that the next Activity started and is blocked.
    """
    tool_completed = [
        entry
        for entry in summary
        if entry["type"] == "ActivityTaskCompleted"
        and entry.get("activity") == "execute_tool"
    ]
    if not tool_completed:
        raise AssertionError(
            "expected execute_tool ActivityTaskCompleted at kill point"
        )
    tool_completed_id = int(tool_completed[-1]["event_id"])
    next_scheduled = [
        entry
        for entry in summary
        if entry["type"] == "ActivityTaskScheduled"
        and entry.get("activity") == "decide_next_action"
        and int(entry["event_id"]) > tool_completed_id
    ]
    if not next_scheduled:
        raise AssertionError(
            "expected next Activity to be scheduled in gate-based scenario"
        )


def build_worker_env(
    *,
    address: str,
    task_queue: str,
    config_path: Path,
    log_path: Path,
    storage_root: Path,
) -> dict[str, str]:
    """Build the environment for one simulator worker subprocess."""
    env = dict(os.environ)
    reports_dir = storage_root / "reports"
    env.update(
        {
            "TEMPORAL_ADDRESS": address,
            "SIM_TASK_QUEUE": task_queue,
            "SIM_CONFIG": str(config_path),
            "SIM_LOG": str(log_path),
            "REPORTS_DIR": str(reports_dir),
            "PUBLICATIONS_DB": str(reports_dir / "publications.db"),
            "PUBLICATIONS_DIR": str(reports_dir / "publications"),
            "PYTHONUNBUFFERED": "1",
        }
    )
    pythonpath = env.get("PYTHONPATH")
    src = str(SRC_ROOT)
    if pythonpath:
        parts = pythonpath.split(os.pathsep)
        if src not in parts:
            env["PYTHONPATH"] = os.pathsep.join([src, *parts])
    else:
        env["PYTHONPATH"] = src
    return env


async def start_sim_worker(
    *,
    env: dict[str, str],
    ready_file: Path,
    stdout_path: Path,
    stderr_path: Path,
    timeout: float = 20.0,
) -> SimWorker:
    """Start one simulator worker subprocess and wait for its ready file."""
    worker_env = dict(env)
    worker_env["SIM_READY_FILE"] = str(ready_file)
    stdout_path.parent.mkdir(parents=True, exist_ok=True)
    stderr_path.parent.mkdir(parents=True, exist_ok=True)
    stdout_handle = await asyncio.to_thread(stdout_path.open, "wb")
    stderr_handle = await asyncio.to_thread(stderr_path.open, "wb")
    try:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-u",
            "-m",
            "openviking_agent.temporal.sim_worker",
            cwd=str(REPO_ROOT),
            env=worker_env,
            stdout=stdout_handle,
            stderr=stderr_handle,
        )
    finally:
        stdout_handle.close()
        stderr_handle.close()

    deadline = time.monotonic() + timeout
    while True:
        if ready_file.exists():
            try:
                payload = json.loads(ready_file.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                payload = None
            if isinstance(payload, dict):
                ready_monotonic = float(payload.get("monotonic", time.monotonic()))
                ready_timestamp = str(
                    payload.get(
                        "started_at",
                        datetime.now(UTC).isoformat(timespec="milliseconds"),
                    )
                )
                worker_pid = int(payload.get("pid", proc.pid))
                return SimWorker(
                    proc=proc,
                    pid=worker_pid,
                    ready_file=ready_file,
                    stdout_path=stdout_path,
                    stderr_path=stderr_path,
                    ready_monotonic=ready_monotonic,
                    ready_timestamp=ready_timestamp,
                    ready_payload=payload,
                )
        if proc.returncode is not None:
            stderr = (
                stderr_path.read_text(encoding="utf-8", errors="replace")
                if stderr_path.exists()
                else ""
            )
            raise RuntimeError(
                f"sim worker exited before ready (code={proc.returncode}): {stderr}"
            )
        if time.monotonic() >= deadline:
            proc.kill()
            await proc.wait()
            stderr = (
                stderr_path.read_text(encoding="utf-8", errors="replace")
                if stderr_path.exists()
                else ""
            )
            raise TimeoutError(
                f"sim worker did not become ready within {timeout}s: {stderr}"
            )
        await asyncio.sleep(0.05)


def _attempts_by_step(
    entries: list[dict[str, Any]], activity_name: str
) -> dict[Any, list[int]]:
    by_step: dict[Any, list[int]] = defaultdict(list)
    for entry in entries:
        if entry.get("activity") != activity_name:
            continue
        if entry.get("outcome") != "started":
            continue
        by_step[entry.get("step")].append(int(entry.get("attempt", 1)))
    return dict(by_step)


def _compute_measurements(
    *,
    sim_log: list[dict[str, Any]],
    result: JobResult,
    workflow_start_monotonic: float,
    completion_monotonic: float,
    kill_issued_monotonic: float | None,
    kill_completed_monotonic: float | None,
    restart_ready_monotonic: float | None,
    trigger_entry: dict[str, Any] | None,
    worker_pids: list[int],
    sqlite_rows_for_key: int,
) -> dict[str, Any]:
    llm_by_step = _attempts_by_step(sim_log, "decide_next_action")
    tool_by_step = _attempts_by_step(sim_log, "execute_tool")
    publish_attempts = [
        int(entry.get("attempt", 1))
        for entry in sim_log
        if entry.get("activity") == "publish_report"
        and entry.get("outcome") == "started"
    ]
    repeated_llm_calls = sum(max(0, len(v) - 1) for v in llm_by_step.values())
    repeated_tool_calls = sum(max(0, len(v) - 1) for v in tool_by_step.values())
    repeated_publish_calls = max(0, len(publish_attempts) - 1)
    duplicate_logical_publications = max(0, sqlite_rows_for_key - 1)
    publication_duplicate_flag = (
        result.publication.duplicate if result.publication else None
    )
    completion_time_seconds = completion_monotonic - workflow_start_monotonic
    kill_to_restart_seconds = (
        restart_ready_monotonic - kill_issued_monotonic
        if restart_ready_monotonic is not None and kill_issued_monotonic is not None
        else None
    )
    kill_completion_to_restart_seconds = (
        restart_ready_monotonic - kill_completed_monotonic
        if restart_ready_monotonic is not None and kill_completed_monotonic is not None
        else None
    )
    restart_to_resumed_seconds = None
    if restart_ready_monotonic is not None and len(worker_pids) >= 2:
        restarted_pid = worker_pids[-1]
        resumed = [
            entry
            for entry in sim_log
            if entry.get("pid") == restarted_pid
            and float(entry.get("monotonic", 0.0)) >= restart_ready_monotonic
        ]
        if resumed:
            restart_to_resumed_seconds = (
                float(resumed[0]["monotonic"]) - restart_ready_monotonic
            )
    restart_to_completion_seconds = (
        completion_monotonic - restart_ready_monotonic
        if restart_ready_monotonic is not None
        else None
    )
    trigger_to_kill_seconds = None
    if trigger_entry is not None and kill_issued_monotonic is not None:
        trigger_monotonic = trigger_entry.get("monotonic")
        if trigger_monotonic is not None:
            trigger_to_kill_seconds = kill_issued_monotonic - float(trigger_monotonic)
    attempt_timestamps = [
        {
            "timestamp": entry.get("timestamp"),
            "monotonic": entry.get("monotonic"),
            "activity": entry.get("activity"),
            "attempt": entry.get("attempt"),
            "step": entry.get("step"),
            "outcome": entry.get("outcome"),
            "pid": entry.get("pid"),
        }
        for entry in sim_log
    ]
    return {
        "completion_time_seconds": completion_time_seconds,
        "kill_to_restart_seconds": kill_to_restart_seconds,
        "kill_completion_to_restart_seconds": kill_completion_to_restart_seconds,
        "restart_to_resumed_seconds": restart_to_resumed_seconds,
        "restart_to_completion_seconds": restart_to_completion_seconds,
        "trigger_to_kill_seconds": trigger_to_kill_seconds,
        "repeated_llm_calls": repeated_llm_calls,
        "repeated_tool_calls": repeated_tool_calls,
        "repeated_publish_calls": repeated_publish_calls,
        "duplicate_logical_publications": duplicate_logical_publications,
        "publication_duplicate_flag": publication_duplicate_flag,
        "llm_attempts_by_step": {str(k): v for k, v in llm_by_step.items()},
        "tool_attempts_by_step": {str(k): v for k, v in tool_by_step.items()},
        "publish_attempts": publish_attempts,
        "attempt_timestamps": attempt_timestamps,
    }


async def run_scenario(
    client: Client,
    scenario: Scenario,
    *,
    address: str,
    work_root: Path | None = None,
) -> dict[str, Any]:
    """Run one scenario in a temporary directory (or ``work_root``)."""
    if work_root is None:
        with tempfile.TemporaryDirectory(prefix=f"recovery-{scenario.name}-") as tmp:
            return await _run_scenario_in_dir(
                client, scenario, address=address, work_dir=Path(tmp)
            )
    work_root = work_root.resolve()
    work_root.mkdir(parents=True, exist_ok=True)
    return await _run_scenario_in_dir(
        client, scenario, address=address, work_dir=work_root
    )


async def _run_scenario_in_dir(
    client: Client,
    scenario: Scenario,
    *,
    address: str,
    work_dir: Path,
) -> dict[str, Any]:
    work_dir = work_dir.resolve()
    started_at = datetime.now(UTC).isoformat(timespec="milliseconds")
    task_queue = f"recovery-{scenario.name}-{uuid.uuid4().hex[:8]}"
    storage_root = work_dir / "storage"
    config_path = work_dir / "sim_config.json"
    log_path = work_dir / "sim_log.jsonl"
    config = json.loads(json.dumps(scenario.config))
    trigger_file: Path | None = None
    if scenario.kill_trigger_file_name:
        trigger_file = work_dir / scenario.kill_trigger_file_name
        pause_config = config.get("workflow_task_pause")
        if isinstance(pause_config, dict):
            pause_config["marker_file"] = str(trigger_file)
    _write_json_atomic(config_path, config)
    env = build_worker_env(
        address=address,
        task_queue=task_queue,
        config_path=config_path,
        log_path=log_path,
        storage_root=storage_root,
    )
    workers: list[SimWorker] = []
    worker_starts: list[dict[str, Any]] = []
    handle: Any = None
    completed = False
    trigger_entry: dict[str, Any] | None = None
    trigger_source: str | None = None
    history_at_kill: list[dict[str, Any]] | None = None
    kill_issued_monotonic: float | None = None
    kill_completed_monotonic: float | None = None
    kill_issued_at: str | None = None
    kill_completed_at: str | None = None
    restart_ready_monotonic: float | None = None
    restart_ready_at: str | None = None
    workflow_start_monotonic = time.monotonic()
    workflow_started_at = datetime.now(UTC).isoformat(timespec="milliseconds")
    try:
        worker = await start_sim_worker(
            env=env,
            ready_file=work_dir / "ready-1.json",
            stdout_path=work_dir / "worker-1.out",
            stderr_path=work_dir / "worker-1.err",
        )
        workers.append(worker)
        worker_starts.append(
            {
                "pid": worker.pid,
                "ready_at": worker.ready_timestamp,
                "ready_monotonic": worker.ready_monotonic,
            }
        )
        start_kwargs: dict[str, Any] = {
            "id": scenario.job.job_id,
            "task_queue": task_queue,
            "result_type": JobResult,
        }
        if scenario.task_timeout_seconds is not None:
            start_kwargs["task_timeout"] = timedelta(
                seconds=scenario.task_timeout_seconds
            )
        workflow_start_monotonic = time.monotonic()
        workflow_started_at = datetime.now(UTC).isoformat(timespec="milliseconds")
        handle = await client.start_workflow(
            AgentJobWorkflow.run, scenario.job, **start_kwargs
        )

        if trigger_file is not None or scenario.kill_trigger is not None:
            if trigger_file is not None:
                trigger_entry = await wait_for_file(
                    trigger_file,
                    timeout=scenario.timeout_seconds,
                    worker=worker,
                )
                trigger_source = "file"
            else:
                assert scenario.kill_trigger is not None
                trigger_entry = await wait_for_log_entry(
                    log_path,
                    scenario.kill_trigger,
                    timeout=scenario.timeout_seconds,
                    worker=worker,
                )
                trigger_source = "log"
            if scenario.capture_history_at_kill:
                history_at_kill = await fetch_history_summary(handle)
                if scenario.history_validator is not None:
                    scenario.history_validator(history_at_kill)
            kill_issued_monotonic = time.monotonic()
            kill_issued_at = datetime.now(UTC).isoformat(timespec="milliseconds")
            await worker.kill()
            kill_completed_monotonic = time.monotonic()
            kill_completed_at = datetime.now(UTC).isoformat(timespec="milliseconds")
            if scenario.restart:
                worker2 = await start_sim_worker(
                    env=env,
                    ready_file=work_dir / "ready-2.json",
                    stdout_path=work_dir / "worker-2.out",
                    stderr_path=work_dir / "worker-2.err",
                )
                workers.append(worker2)
                worker = worker2
                restart_ready_monotonic = worker2.ready_monotonic
                restart_ready_at = worker2.ready_timestamp
                worker_starts.append(
                    {
                        "pid": worker2.pid,
                        "ready_at": worker2.ready_timestamp,
                        "ready_monotonic": worker2.ready_monotonic,
                    }
                )
        result = await asyncio.wait_for(
            handle.result(), timeout=scenario.timeout_seconds
        )
        completed = True
        completion_monotonic = time.monotonic()
        completed_at = datetime.now(UTC).isoformat(timespec="milliseconds")
    finally:
        for started_worker in workers:
            with contextlib.suppress(Exception):
                await started_worker.stop()
        if handle is not None and not completed:
            with contextlib.suppress(Exception):
                await handle.terminate()

    sim_log = read_sim_log(log_path)
    reports_dir = storage_root / "reports"
    publications_db = reports_dir / "publications.db"
    idempotency_key = f"{scenario.job.job_id}:publish:final"
    sqlite_rows_total, sqlite_rows_for_key = count_publication_rows(
        publications_db, idempotency_key
    )
    worker_pids = [started_worker.pid for started_worker in workers]
    measurements = _compute_measurements(
        sim_log=sim_log,
        result=result,
        workflow_start_monotonic=workflow_start_monotonic,
        completion_monotonic=completion_monotonic,
        kill_issued_monotonic=kill_issued_monotonic,
        kill_completed_monotonic=kill_completed_monotonic,
        restart_ready_monotonic=restart_ready_monotonic,
        trigger_entry=trigger_entry,
        worker_pids=worker_pids,
        sqlite_rows_for_key=sqlite_rows_for_key,
    )
    finished_at = datetime.now(UTC).isoformat(timespec="milliseconds")
    return {
        "scenario": scenario.name,
        "temporal_address": address,
        "task_queue": task_queue,
        "job_id": scenario.job.job_id,
        "workflow_id": scenario.job.job_id,
        "status": result.status,
        "error": result.error,
        "steps_completed": result.steps_completed,
        "report": result.report,
        "report_uri": result.report_uri,
        "publication": dataclasses.asdict(result.publication)
        if result.publication
        else None,
        "result": dataclasses.asdict(result),
        "measurements": measurements,
        "simulator_log": sim_log,
        "attempt_timestamps": measurements["attempt_timestamps"],
        "sqlite_rows_total": sqlite_rows_total,
        "sqlite_rows_for_key": sqlite_rows_for_key,
        "worker_pids": worker_pids,
        "worker_starts": worker_starts,
        "trigger_entry": trigger_entry,
        "trigger_source": trigger_source,
        "history_at_kill": history_at_kill,
        "kill_point": scenario.kill_point,
        "kill_landed_during": scenario.kill_landed_during,
        "task_timeout_seconds": scenario.task_timeout_seconds,
        "timeout_overrides": {
            "decide_timeout_seconds": scenario.job.decide_timeout_seconds,
            "tool_timeout_seconds": scenario.job.tool_timeout_seconds,
            "storage_timeout_seconds": scenario.job.storage_timeout_seconds,
        },
        "job": _job_to_dict(scenario.job),
        "config": config,
        "metadata": scenario.metadata,
        "workflow_started_at": workflow_started_at,
        "completed_at": completed_at,
        "kill_issued_at": kill_issued_at,
        "kill_completed_at": kill_completed_at,
        "restart_ready_at": restart_ready_at,
        "started_at": started_at,
        "finished_at": finished_at,
    }


__all__ = [
    "Scenario",
    "SimWorker",
    "build_worker_env",
    "count_publication_rows",
    "fetch_history_summary",
    "make_job",
    "read_sim_log",
    "run_scenario",
    "start_sim_worker",
    "summarize_history",
    "validate_between_steps_history",
    "validate_next_activity_gated_history",
    "wait_for_file",
    "wait_for_log_entry",
]
