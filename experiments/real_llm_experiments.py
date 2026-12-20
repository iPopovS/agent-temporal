"""Run real-LLM Temporal baseline and recovery experiments.

Run from the repository root::

    python experiments/real_llm_experiments.py

The script uses the existing Temporal server (``TEMPORAL_ADDRESS`` or
``localhost:7233``), starts a real worker subprocess running the production
Activities on a unique task queue, and writes raw measurements to
``experiments/results/real_llm_experiments.json`` and ``.csv``.

Scenarios:

* ``baseline`` - one real-LLM job with production timeout defaults.
* ``llm_kill`` - kill the worker during ``decide_next_action`` step 0 attempt 1
  and restart it. The existing test-only ``decide_timeout_seconds`` override is
  used so the lost Activity is detected quickly; production defaults are
  unchanged.

Real-LLM results are kept separate from the deterministic simulator results in
``experiments/results/recovery_experiments.json``.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import csv
import dataclasses
import json
import os
import platform
import sqlite3
import sys
import tempfile
import time
import uuid
from collections import defaultdict
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = REPO_ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

import temporalio
from dotenv import load_dotenv
from temporalio.client import Client

from openviking_agent.temporal.models import JobInput, JobResult
from openviking_agent.temporal.workflows import AgentJobWorkflow

DEFAULT_QUESTION = (
    "Who is the individual associated with the cryptocurrency industry "
    "facing a criminal trial?"
)
DEFAULT_TENANT = "tenant-real-llm"
DEFAULT_DEADLINE_SECONDS = 300.0
DEFAULT_RECOVERY_DECIDE_TIMEOUT_SECONDS = 20.0
PRICING_NOTE = (
    "No pricing is documented for the configured router/model; "
    "monetary cost is not computed."
)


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
class RealWorker:
    """Handle to one real-LLM worker subprocess."""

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
            for pid in {self.pid, self.proc.pid}:
                await _taskkill(pid)
            if self.proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    self.proc.kill()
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


def build_worker_env(
    *,
    address: str,
    task_queue: str,
    work_dir: Path,
) -> dict[str, str]:
    """Build the environment for one real-LLM worker subprocess."""
    env = dict(os.environ)
    reports_dir = work_dir / "reports"
    trace_dir = work_dir / "traces"
    env.update(
        {
            "TEMPORAL_ADDRESS": address,
            "REAL_TASK_QUEUE": task_queue,
            "REPORTS_DIR": str(reports_dir),
            "PUBLICATIONS_DB": str(reports_dir / "publications.db"),
            "PUBLICATIONS_DIR": str(reports_dir / "publications"),
            "TEMPORAL_TRACE_DIR": str(trace_dir),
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


async def start_real_worker(
    *,
    env: dict[str, str],
    ready_file: Path,
    stdout_path: Path,
    stderr_path: Path,
    timeout: float = 60.0,
) -> RealWorker:
    """Start one real-LLM worker subprocess and wait for its ready file."""
    worker_env = dict(env)
    worker_env["REAL_READY_FILE"] = str(ready_file)
    stdout_path.parent.mkdir(parents=True, exist_ok=True)
    stderr_path.parent.mkdir(parents=True, exist_ok=True)
    stdout_handle = await asyncio.to_thread(stdout_path.open, "wb")
    stderr_handle = await asyncio.to_thread(stderr_path.open, "wb")
    try:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-u",
            str(REPO_ROOT / "experiments" / "real_llm_worker.py"),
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
                return RealWorker(
                    proc=proc,
                    pid=int(payload.get("pid", proc.pid)),
                    ready_file=ready_file,
                    stdout_path=stdout_path,
                    stderr_path=stderr_path,
                    ready_monotonic=float(payload.get("monotonic", time.monotonic())),
                    ready_timestamp=str(payload.get("started_at", "")),
                    ready_payload=payload,
                )
        if proc.returncode is not None:
            stderr = (
                stderr_path.read_text(encoding="utf-8", errors="replace")
                if stderr_path.exists()
                else ""
            )
            raise RuntimeError(
                f"real worker exited before ready (code={proc.returncode}): {stderr}"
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
                f"real worker did not become ready within {timeout}s: {stderr}"
            )
        await asyncio.sleep(0.05)


def read_trace(path: Path) -> list[dict[str, Any]]:
    """Read all valid JSONL records from a per-job structured trace."""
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


async def wait_for_trace_event(
    trace_path: Path,
    predicate: Callable[[dict[str, Any]], bool],
    *,
    timeout: float,
    worker: RealWorker | None = None,
    poll_interval: float = 0.05,
) -> dict[str, Any]:
    """Wait until a per-job trace record matches ``predicate``."""
    deadline = time.monotonic() + timeout
    while True:
        entries = read_trace(trace_path)
        for entry in entries:
            if predicate(entry):
                return entry
        if worker is not None and worker.proc.returncode is not None:
            raise RuntimeError(
                "real worker exited before trigger "
                f"(code={worker.proc.returncode}): {worker.stderr_text()}"
            )
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"timed out waiting for trace trigger; entries={entries}"
            )
        await asyncio.sleep(poll_interval)


def count_publication_rows(db_path: Path, idempotency_key: str) -> tuple[int, int]:
    """Return ``(total_rows, rows_for_key)`` from the publication SQLite DB."""
    if not db_path.exists():
        return 0, 0
    try:
        with closing(sqlite3.connect(db_path, timeout=30)) as conn:
            total = int(conn.execute("SELECT COUNT(*) FROM publications").fetchone()[0])
            key_count = int(
                conn.execute(
                    "SELECT COUNT(*) FROM publications WHERE idempotency_key = ?",
                    (idempotency_key,),
                ).fetchone()[0]
            )
            return total, key_count
    except sqlite3.Error:
        return 0, 0


def _parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def summarize_trace(entries: list[dict[str, Any]]) -> dict[str, Any]:
    """Summarize Activity attempts and token usage from a per-job trace."""
    llm_started = [
        entry
        for entry in entries
        if entry.get("event") == "activity_started"
        and entry.get("activity_name") == "decide_next_action"
    ]
    llm_succeeded = [
        entry
        for entry in entries
        if entry.get("event") == "activity_succeeded"
        and entry.get("activity_name") == "decide_next_action"
    ]
    tool_started = [
        entry
        for entry in entries
        if entry.get("event") == "activity_started"
        and entry.get("activity_name") == "execute_tool"
    ]
    publish_started = [
        entry
        for entry in entries
        if entry.get("event") == "activity_started"
        and entry.get("activity_name") == "publish_report"
    ]

    llm_attempts_by_step: dict[str, list[int]] = defaultdict(list)
    for entry in llm_started:
        step = entry.get("step_number")
        attempt = entry.get("attempt")
        if step is not None and attempt is not None:
            llm_attempts_by_step[str(step)].append(int(attempt))
    tool_attempts_by_step: dict[str, list[int]] = defaultdict(list)
    for entry in tool_started:
        step = entry.get("step_number")
        attempt = entry.get("attempt")
        if step is not None and attempt is not None:
            tool_attempts_by_step[str(step)].append(int(attempt))

    repeated_llm_calls = sum(max(0, len(v) - 1) for v in llm_attempts_by_step.values())
    repeated_tool_calls = sum(
        max(0, len(v) - 1) for v in tool_attempts_by_step.values()
    )
    repeated_publish_calls = max(0, len(publish_started) - 1)

    llm_usage_by_call: list[dict[str, Any]] = []
    total_input = 0
    total_output = 0
    total_tokens = 0
    usage_available = False
    for entry in llm_succeeded:
        details = entry.get("details") or {}
        usage = details.get("llm_usage") if isinstance(details, dict) else None
        if not isinstance(usage, dict):
            continue
        call = {
            "step_number": entry.get("step_number"),
            "attempt": entry.get("attempt"),
            "available": bool(usage.get("available")),
            "input": usage.get("input"),
            "output": usage.get("output"),
            "total": usage.get("total"),
            "model": usage.get("model"),
        }
        llm_usage_by_call.append(call)
        if call["available"]:
            usage_available = True
            total_input += int(call["input"] or 0)
            total_output += int(call["output"] or 0)
            total_tokens += int(call["total"] or 0)

    activity_events: list[dict[str, Any]] = []
    for entry in entries:
        event = entry.get("event")
        if event not in {"activity_started", "activity_succeeded", "activity_failed"}:
            continue
        details = entry.get("details") or {}
        filtered_details: dict[str, Any] = {}
        if isinstance(details, dict):
            if "llm_usage" in details:
                filtered_details["llm_usage"] = details["llm_usage"]
            if "short_circuit" in details:
                filtered_details["short_circuit"] = details["short_circuit"]
        activity_events.append(
            {
                "timestamp": entry.get("timestamp"),
                "event": event,
                "activity_name": entry.get("activity_name"),
                "activity_id": entry.get("activity_id"),
                "attempt": entry.get("attempt"),
                "step_number": entry.get("step_number"),
                "outcome": entry.get("outcome"),
                "decision": entry.get("decision"),
                "tool_name": entry.get("tool_name"),
                "publication_id": entry.get("publication_id"),
                "duplicate": entry.get("duplicate"),
                "error": entry.get("error"),
                "details": filtered_details,
            }
        )

    return {
        "llm_attempts": len(llm_started),
        "llm_completed_calls": len(llm_succeeded),
        "tool_attempts": len(tool_started),
        "publish_attempts": len(publish_started),
        "llm_attempts_by_step": dict(llm_attempts_by_step),
        "tool_attempts_by_step": dict(tool_attempts_by_step),
        "repeated_llm_calls": repeated_llm_calls,
        "repeated_tool_calls": repeated_tool_calls,
        "repeated_publish_calls": repeated_publish_calls,
        "token_usage_available": usage_available,
        "token_usage": {
            "input": total_input if usage_available else None,
            "output": total_output if usage_available else None,
            "total": total_tokens if usage_available else None,
        },
        "llm_usage_by_call": llm_usage_by_call,
        "activity_events": activity_events,
    }


def build_job(
    *,
    question: str,
    tenant_id: str,
    deadline_seconds: float,
    decide_timeout_seconds: float | None,
) -> JobInput:
    """Build a real-LLM JobInput with production defaults unless overridden."""
    now = datetime.now(UTC)
    job_id = f"job-real-{uuid.uuid4()}"
    return JobInput(
        job_id=job_id,
        tenant_id=tenant_id,
        created_at=now,
        deadline_at=now + timedelta(seconds=deadline_seconds),
        priority=0,
        idempotency_key=f"{tenant_id}:{job_id}",
        document_ids=[],
        question=question,
        require_approval=False,
        max_steps=16,
        decide_timeout_seconds=decide_timeout_seconds,
        tool_timeout_seconds=None,
        storage_timeout_seconds=None,
    )


async def run_scenario(
    client: Client,
    *,
    scenario: str,
    address: str,
    question: str,
    tenant_id: str,
    deadline_seconds: float,
    recovery_decide_timeout_seconds: float,
    timeout_seconds: float,
) -> dict[str, Any]:
    """Run one real-LLM scenario in a temporary directory."""
    with tempfile.TemporaryDirectory(prefix=f"real-llm-{scenario}-") as tmp:
        work_dir = Path(tmp)
        task_queue = f"real-llm-{scenario}-{uuid.uuid4().hex[:8]}"
        env = build_worker_env(
            address=address, task_queue=task_queue, work_dir=work_dir
        )
        trace_dir = work_dir / "traces"
        reports_dir = work_dir / "reports"
        workers: list[RealWorker] = []
        worker_starts: list[dict[str, Any]] = []
        handle: Any = None
        completed = False
        kill_issued_monotonic: float | None = None
        kill_issued_at: str | None = None
        kill_completed_at: str | None = None
        restart_ready_monotonic: float | None = None
        restart_ready_at: str | None = None
        trigger_entry: dict[str, Any] | None = None
        decide_timeout = (
            recovery_decide_timeout_seconds if scenario == "llm_kill" else None
        )
        job = build_job(
            question=question,
            tenant_id=tenant_id,
            deadline_seconds=deadline_seconds,
            decide_timeout_seconds=decide_timeout,
        )
        trace_path = trace_dir / "temporal" / f"{job.job_id}.jsonl"
        started_at = datetime.now(UTC).isoformat(timespec="milliseconds")
        try:
            worker = await start_real_worker(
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
            workflow_start_monotonic = time.monotonic()
            workflow_started_at = datetime.now(UTC).isoformat(timespec="milliseconds")
            handle = await client.start_workflow(
                AgentJobWorkflow.run,
                job,
                id=job.job_id,
                task_queue=task_queue,
                result_type=JobResult,
            )
            if scenario == "llm_kill":
                trigger_entry = await wait_for_trace_event(
                    trace_path,
                    lambda entry: (
                        entry.get("event") == "activity_started"
                        and entry.get("activity_name") == "decide_next_action"
                        and entry.get("attempt") == 1
                        and entry.get("step_number") == 0
                    ),
                    timeout=timeout_seconds,
                    worker=worker,
                )
                kill_issued_monotonic = time.monotonic()
                kill_issued_at = datetime.now(UTC).isoformat(timespec="milliseconds")
                await worker.kill()
                kill_completed_at = datetime.now(UTC).isoformat(timespec="milliseconds")
                worker2 = await start_real_worker(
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
            result = await asyncio.wait_for(handle.result(), timeout=timeout_seconds)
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

        entries = read_trace(trace_path)
        summary = summarize_trace(entries)
        idempotency_key = f"{job.job_id}:publish:final"
        sqlite_rows_total, sqlite_rows_for_key = count_publication_rows(
            reports_dir / "publications.db", idempotency_key
        )
        duration_seconds = completion_monotonic - workflow_start_monotonic
        kill_to_restart_seconds = (
            restart_ready_monotonic - kill_issued_monotonic
            if restart_ready_monotonic is not None and kill_issued_monotonic is not None
            else None
        )
        restart_to_resumed_seconds = None
        if restart_ready_monotonic is not None:
            restart_dt = _parse_iso(restart_ready_at)
            resumed = [
                entry
                for entry in entries
                if entry.get("event") == "activity_started"
                and _parse_iso(entry.get("timestamp")) is not None
                and restart_dt is not None
                and _parse_iso(entry.get("timestamp")) >= restart_dt
            ]
            if resumed and restart_dt is not None:
                resumed_dt = _parse_iso(resumed[0].get("timestamp"))
                if resumed_dt is not None:
                    restart_to_resumed_seconds = (
                        resumed_dt - restart_dt
                    ).total_seconds()
        restart_to_completion_seconds = (
            completion_monotonic - restart_ready_monotonic
            if restart_ready_monotonic is not None
            else None
        )
        return {
            "scenario": scenario,
            "job_id": job.job_id,
            "workflow_id": job.job_id,
            "task_queue": task_queue,
            "model": os.getenv("MODEL"),
            "status": result.status,
            "answer": result.report,
            "error": result.error,
            "steps_completed": result.steps_completed,
            "duration_seconds": duration_seconds,
            "publication": dataclasses.asdict(result.publication)
            if result.publication
            else None,
            "sqlite_rows_total": sqlite_rows_total,
            "sqlite_rows_for_key": sqlite_rows_for_key,
            "duplicate_logical_publications": max(0, sqlite_rows_for_key - 1),
            "decide_timeout_seconds": decide_timeout,
            "kill_point": (
                "during decide_next_action step 0 attempt 1 "
                "(after activity_started, before activity_succeeded)"
                if scenario == "llm_kill"
                else None
            ),
            "kill_issued_at": kill_issued_at,
            "kill_completed_at": kill_completed_at,
            "restart_ready_at": restart_ready_at,
            "kill_to_restart_seconds": kill_to_restart_seconds,
            "restart_to_resumed_seconds": restart_to_resumed_seconds,
            "restart_to_completion_seconds": restart_to_completion_seconds,
            "trigger_entry": trigger_entry,
            "worker_pids": [started_worker.pid for started_worker in workers],
            "worker_starts": worker_starts,
            "workflow_started_at": workflow_started_at,
            "completed_at": completed_at,
            "started_at": started_at,
            "finished_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "measurements": summary,
            "pricing": None,
            "pricing_note": PRICING_NOTE,
        }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run real-LLM Temporal baseline and recovery experiments."
    )
    parser.add_argument(
        "--scenario",
        action="append",
        choices=["baseline", "llm_kill"],
        default=None,
        help="Scenario to run (repeatable). Default: both.",
    )
    parser.add_argument("--runs", type=int, default=1, help="Runs per scenario.")
    parser.add_argument(
        "--output-dir",
        default=str(REPO_ROOT / "experiments" / "results"),
        help="Directory for JSON/CSV results.",
    )
    parser.add_argument(
        "--address",
        default=os.getenv("TEMPORAL_ADDRESS", "localhost:7233"),
        help="Temporal address.",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=180.0,
        help="Per-scenario timeout in seconds.",
    )
    parser.add_argument(
        "--question",
        default=DEFAULT_QUESTION,
        help="Question for the real-LLM job.",
    )
    parser.add_argument(
        "--tenant",
        default=DEFAULT_TENANT,
        help="Tenant id for the real-LLM job.",
    )
    parser.add_argument(
        "--deadline-seconds",
        type=float,
        default=DEFAULT_DEADLINE_SECONDS,
        help="Job deadline in seconds.",
    )
    parser.add_argument(
        "--recovery-decide-timeout-seconds",
        type=float,
        default=DEFAULT_RECOVERY_DECIDE_TIMEOUT_SECONDS,
        help=(
            "Test-only decide_next_action start-to-close timeout override for "
            "the llm_kill recovery scenario."
        ),
    )
    return parser.parse_args(argv)


def _error_result(scenario: str, run_index: int, exc: BaseException) -> dict[str, Any]:
    return {
        "run_index": run_index,
        "scenario": scenario,
        "status": "ERROR",
        "error": f"{type(exc).__name__}: {exc}",
        "answer": None,
        "duration_seconds": None,
        "measurements": {},
        "pricing": None,
        "pricing_note": PRICING_NOTE,
    }


CSV_FIELDS = [
    "run_index",
    "scenario",
    "status",
    "error",
    "answer",
    "duration_seconds",
    "decide_timeout_seconds",
    "llm_attempts",
    "llm_completed_calls",
    "tool_attempts",
    "publish_attempts",
    "repeated_llm_calls",
    "repeated_tool_calls",
    "repeated_publish_calls",
    "token_usage_available",
    "input_tokens",
    "output_tokens",
    "total_tokens",
    "sqlite_rows_total",
    "sqlite_rows_for_key",
    "duplicate_logical_publications",
    "publication_id",
    "publication_duplicate",
    "kill_to_restart_seconds",
    "restart_to_resumed_seconds",
    "restart_to_completion_seconds",
    "model",
]


def _write_csv(path: Path, results: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_FIELDS)
        writer.writeheader()
        for result in results:
            measurements = result.get("measurements") or {}
            token_usage = measurements.get("token_usage") or {}
            publication = result.get("publication") or {}
            writer.writerow(
                {
                    "run_index": result.get("run_index"),
                    "scenario": result.get("scenario"),
                    "status": result.get("status"),
                    "error": result.get("error"),
                    "answer": result.get("answer"),
                    "duration_seconds": result.get("duration_seconds"),
                    "decide_timeout_seconds": result.get("decide_timeout_seconds"),
                    "llm_attempts": measurements.get("llm_attempts"),
                    "llm_completed_calls": measurements.get("llm_completed_calls"),
                    "tool_attempts": measurements.get("tool_attempts"),
                    "publish_attempts": measurements.get("publish_attempts"),
                    "repeated_llm_calls": measurements.get("repeated_llm_calls"),
                    "repeated_tool_calls": measurements.get("repeated_tool_calls"),
                    "repeated_publish_calls": measurements.get(
                        "repeated_publish_calls"
                    ),
                    "token_usage_available": measurements.get("token_usage_available"),
                    "input_tokens": token_usage.get("input"),
                    "output_tokens": token_usage.get("output"),
                    "total_tokens": token_usage.get("total"),
                    "sqlite_rows_total": result.get("sqlite_rows_total"),
                    "sqlite_rows_for_key": result.get("sqlite_rows_for_key"),
                    "duplicate_logical_publications": result.get(
                        "duplicate_logical_publications"
                    ),
                    "publication_id": publication.get("publication_id"),
                    "publication_duplicate": publication.get("duplicate"),
                    "kill_to_restart_seconds": result.get("kill_to_restart_seconds"),
                    "restart_to_resumed_seconds": result.get(
                        "restart_to_resumed_seconds"
                    ),
                    "restart_to_completion_seconds": result.get(
                        "restart_to_completion_seconds"
                    ),
                    "model": result.get("model"),
                }
            )


async def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    load_dotenv(REPO_ROOT / ".env")
    scenarios = args.scenario or ["baseline", "llm_kill"]
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    client = await Client.connect(args.address)
    results: list[dict[str, Any]] = []
    errors = 0
    for run_index in range(args.runs):
        for scenario in scenarios:
            print(
                f"Running real-LLM run={run_index} scenario={scenario} ...",
                flush=True,
            )
            try:
                result = await run_scenario(
                    client,
                    scenario=scenario,
                    address=args.address,
                    question=args.question,
                    tenant_id=args.tenant,
                    deadline_seconds=args.deadline_seconds,
                    recovery_decide_timeout_seconds=(
                        args.recovery_decide_timeout_seconds
                    ),
                    timeout_seconds=args.timeout,
                )
                result["run_index"] = run_index
                results.append(result)
                measurements = result.get("measurements") or {}
                print(
                    f"  status={result.get('status')} "
                    f"duration={result.get('duration_seconds')} "
                    f"llm_attempts={measurements.get('llm_attempts')} "
                    f"repeated_llm={measurements.get('repeated_llm_calls')} "
                    f"tokens={measurements.get('token_usage')} "
                    f"duplicates={result.get('duplicate_logical_publications')}",
                    flush=True,
                )
            except Exception as exc:  # noqa: BLE001 - record and continue
                errors += 1
                error_result = _error_result(scenario, run_index, exc)
                results.append(error_result)
                print(f"  ERROR {type(exc).__name__}: {exc}", flush=True)
    payload = {
        "generated_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
        "temporal_address": args.address,
        "runs": args.runs,
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "temporalio": getattr(temporalio, "__version__", "unknown"),
            "model": os.getenv("MODEL"),
        },
        "pricing": None,
        "pricing_note": PRICING_NOTE,
        "results": results,
    }
    json_path = output_dir / "real_llm_experiments.json"
    json_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n",
        encoding="utf-8",
    )
    csv_path = output_dir / "real_llm_experiments.csv"
    _write_csv(csv_path, results)
    print(f"Wrote {json_path}", flush=True)
    print(f"Wrote {csv_path}", flush=True)
    if errors:
        print(f"{errors} real-LLM scenario run(s) failed", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
