"""Run one real-LLM job through the production Worker and CLI.

This is the separate real-model demonstration for Part 1. It starts the
production Worker (``python -m openviking_agent.temporal.worker``) on the
configured Temporal Server, creates one job with the CLI ``starter create``
using a stable idempotency key, polls ``starter status`` until the job is
terminal, and independently verifies the report file, the SQLite publication
row and the publication JSON artifact.

All other Part 1 failure/load measurements are deterministic and simulated
(see ``worker_restart_experiment.py``). This script makes real LLM calls
against the configured model and reads the existing OpenViking corpus; it
never prints or stores the API key.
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
import threading
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import fault_harness
from dotenv import load_dotenv
from temporalio.client import Client, WorkflowFailureError

from openviking_agent.temporal.models import JobResult
from openviking_agent.temporal.observability import redact

_REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_QUESTION = (
    "Who is the individual associated with the cryptocurrency industry "
    "facing a criminal trial?"
)
DEFAULT_TENANT = "tenant-real-llm"
DEFAULT_DEADLINE_SECONDS = 600
DEFAULT_MAX_STEPS = 16
DEFAULT_TIMEOUT_SECONDS = 600
TERMINAL_STATUSES = {"SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT"}


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _epoch_utc(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, UTC).isoformat()


def _parse_json_log_line(line: str) -> dict[str, Any] | None:
    start = line.find("{")
    if start == -1:
        return None
    try:
        payload = json.loads(line[start:])
    except json.JSONDecodeError:
        return None
    return payload if isinstance(payload, dict) else None


def _parse_key_values(text: str) -> dict[str, str]:
    values: dict[str, str] = {}
    for line in text.splitlines():
        if ": " not in line:
            continue
        key, value = line.split(": ", 1)
        key = key.strip()
        if key and " " not in key:
            values[key] = value.strip()
    return values


def _is_terminal_status(stdout: str) -> bool:
    for line in stdout.splitlines():
        if line.startswith("status: "):
            value = line.split(": ", 1)[1].strip()
            if value in TERMINAL_STATUSES:
                return True
    return False


class _WorkerLogReader:
    """Drain the Worker's stdout/stderr to a log file and signal readiness."""

    def __init__(self, process: subprocess.Popen, log_path: Path) -> None:
        self.process = process
        self.log_path = log_path
        self.ready = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        assert self.process.stdout is not None
        with self.log_path.open("w", encoding="utf-8") as handle:
            for line in self.process.stdout:
                handle.write(line)
                handle.flush()
                if "Worker started on" in line:
                    self.ready.set()
        self.ready.set()

    def wait_ready(self, timeout: float) -> bool:
        return self.ready.wait(timeout)

    def join(self, timeout: float = 5.0) -> None:
        self._thread.join(timeout=timeout)


def _parse_worker_events(log_path: Path, job_id: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    if not log_path.is_file():
        return events
    for line in log_path.read_text(
        encoding="utf-8", errors="replace"
    ).splitlines():
        payload = _parse_json_log_line(line)
        if payload is None:
            continue
        if payload.get("job_id") == job_id:
            events.append(payload)
    return events


def _summarize_usage(events: list[dict[str, Any]]) -> dict[str, Any]:
    decisions = [
        event
        for event in events
        if event.get("event") == "decision_completed"
        and event.get("llm_called") is True
    ]
    if not decisions:
        return {
            "status": "not available in captured logs",
            "input_tokens": None,
            "output_tokens": None,
            "total_tokens": None,
            "calls_with_usage": 0,
            "calls_without_usage": 0,
            "llm_calls": 0,
        }
    input_tokens = output_tokens = total_tokens = 0
    calls_with_usage = 0
    calls_without_usage = 0
    for event in decisions:
        usage = event.get("usage")
        if isinstance(usage, dict):
            calls_with_usage += 1
            input_tokens += int(usage.get("input_tokens") or 0)
            output_tokens += int(usage.get("output_tokens") or 0)
            total_tokens += int(usage.get("total_tokens") or 0)
        else:
            calls_without_usage += 1
    if calls_with_usage == 0:
        return {
            "status": "not reported by provider",
            "input_tokens": None,
            "output_tokens": None,
            "total_tokens": None,
            "calls_with_usage": 0,
            "calls_without_usage": calls_without_usage,
            "llm_calls": len(decisions),
        }
    return {
        "status": (
            "reported by provider"
            if calls_without_usage == 0
            else "partially reported by provider"
        ),
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "total_tokens": total_tokens,
        "calls_with_usage": calls_with_usage,
        "calls_without_usage": calls_without_usage,
        "llm_calls": len(decisions),
    }


def _publication_verification(
    storage_root: Path, key: str, result: Any
) -> dict[str, Any]:
    db_path = storage_root / "publications.db"
    artifacts_dir = storage_root / "publications"
    rows = distinct_keys = distinct_ids = rows_for_key = 0
    row = None
    if db_path.is_file():
        with sqlite3.connect(db_path) as conn:
            rows = conn.execute("SELECT COUNT(*) FROM publications").fetchone()[0]
            distinct_keys = conn.execute(
                "SELECT COUNT(DISTINCT idempotency_key) FROM publications"
            ).fetchone()[0]
            distinct_ids = conn.execute(
                "SELECT COUNT(DISTINCT publication_id) FROM publications"
            ).fetchone()[0]
            rows_for_key = conn.execute(
                "SELECT COUNT(*) FROM publications WHERE idempotency_key = ?",
                (key,),
            ).fetchone()[0]
            row = conn.execute(
                "SELECT idempotency_key, publication_id, job_id, tenant_id, "
                "report_uri, created_at FROM publications "
                "WHERE idempotency_key = ?",
                (key,),
            ).fetchone()
    artifacts = (
        sorted(artifacts_dir.glob("*.json")) if artifacts_dir.is_dir() else []
    )
    publication_id = row[1] if row is not None else None
    artifact_path = (
        artifacts_dir / f"{publication_id}.json" if publication_id else None
    )
    artifact_payload = None
    if artifact_path is not None and artifact_path.is_file():
        artifact_payload = json.loads(
            artifact_path.read_text(encoding="utf-8")
        )
    report_path = None
    report_text = None
    if result is not None and getattr(result, "report_uri", None):
        report_path = fault_harness.uri_to_path(result.report_uri)
        if report_path.is_file():
            report_text = report_path.read_text(encoding="utf-8")
    publication = getattr(result, "publication", None) if result else None
    return {
        "idempotency_key": key,
        "rows": rows,
        "rows_for_key": rows_for_key,
        "distinct_idempotency_keys": distinct_keys,
        "distinct_publication_ids": distinct_ids,
        "duplicate_logical_publications": rows - distinct_keys,
        "artifacts": len(artifacts),
        "publication_id": publication_id,
        "sqlite_row": (
            {
                "idempotency_key": row[0],
                "publication_id": row[1],
                "job_id": row[2],
                "tenant_id": row[3],
                "report_uri": row[4],
                "created_at": row[5],
            }
            if row is not None
            else None
        ),
        "artifact_path": str(artifact_path) if artifact_path else None,
        "artifact_payload": artifact_payload,
        "report_path": str(report_path) if report_path else None,
        "report_text": report_text,
        "result_publication_id": getattr(publication, "publication_id", None),
        "result_duplicate": getattr(publication, "duplicate", None),
        "result_report_uri": getattr(result, "report_uri", None) if result else None,
        "result_status": getattr(result, "status", None) if result else None,
        "result_steps_completed": (
            getattr(result, "steps_completed", None) if result else None
        ),
        "result_error": getattr(result, "error", None) if result else None,
    }


def _secret_scan(secret: str | None, paths: list[Path]) -> dict[str, Any]:
    if not secret or len(secret) < 4:
        return {
            "env_key_present": bool(secret),
            "checked_files": 0,
            "occurrences": 0,
            "passed": True,
            "note": "no secret value available to scan",
        }
    checked = 0
    occurrences = 0
    for path in paths:
        if not path.is_file():
            continue
        checked += 1
        text = path.read_text(encoding="utf-8", errors="replace")
        occurrences += text.count(secret)
    return {
        "env_key_present": True,
        "checked_files": checked,
        "occurrences": occurrences,
        "passed": occurrences == 0,
    }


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


CSV_COLUMNS = [
    "run_id",
    "simulated",
    "model",
    "question",
    "job_id",
    "workflow_id",
    "workflow_run_id",
    "idempotency_key",
    "status",
    "steps_completed",
    "started_at_utc",
    "completed_at_utc",
    "completion_duration_monotonic_seconds",
    "workflow_started_at_utc",
    "workflow_closed_at_utc",
    "activity_attempts",
    "repeated_computations",
    "token_usage_status",
    "input_tokens",
    "output_tokens",
    "total_tokens",
    "llm_calls",
    "calls_with_usage",
    "calls_without_usage",
    "monetary_cost_status",
    "publication_rows",
    "publication_rows_for_key",
    "duplicate_logical_publications",
    "publication_artifacts",
    "publication_id",
    "report_path",
    "artifact_path",
    "secret_scan_passed",
    "notes",
]


def _csv_row(record: dict[str, Any]) -> dict[str, Any]:
    usage = record.get("token_usage", {})
    publication = record.get("publication", {})
    return {
        "run_id": record.get("run_id"),
        "simulated": record.get("simulated"),
        "model": record.get("model"),
        "question": record.get("question"),
        "job_id": record.get("job_id"),
        "workflow_id": record.get("workflow_id"),
        "workflow_run_id": record.get("workflow_run_id"),
        "idempotency_key": record.get("idempotency_key"),
        "status": record.get("status"),
        "steps_completed": record.get("steps_completed"),
        "started_at_utc": record.get("started_at_utc"),
        "completed_at_utc": record.get("completed_at_utc"),
        "completion_duration_monotonic_seconds": record.get(
            "completion_duration_monotonic_seconds"
        ),
        "workflow_started_at_utc": record.get("workflow_started_at_utc"),
        "workflow_closed_at_utc": record.get("workflow_closed_at_utc"),
        "activity_attempts": json.dumps(
            record.get("activity_attempts", {}), sort_keys=True
        ),
        "repeated_computations": json.dumps(
            record.get("repeated_computations", {}), sort_keys=True
        ),
        "token_usage_status": usage.get("status"),
        "input_tokens": usage.get("input_tokens"),
        "output_tokens": usage.get("output_tokens"),
        "total_tokens": usage.get("total_tokens"),
        "llm_calls": usage.get("llm_calls"),
        "calls_with_usage": usage.get("calls_with_usage"),
        "calls_without_usage": usage.get("calls_without_usage"),
        "monetary_cost_status": record.get("monetary_cost", {}).get("status"),
        "publication_rows": publication.get("rows"),
        "publication_rows_for_key": publication.get("rows_for_key"),
        "duplicate_logical_publications": publication.get(
            "duplicate_logical_publications"
        ),
        "publication_artifacts": publication.get("artifacts"),
        "publication_id": publication.get("publication_id"),
        "report_path": publication.get("report_path"),
        "artifact_path": publication.get("artifact_path"),
        "secret_scan_passed": record.get("secret_scan", {}).get("passed"),
        "notes": record.get("notes"),
    }


def _write_outputs(
    output_dir: Path, record: dict[str, Any], raw_files: dict[str, Path]
) -> dict[str, str]:
    output_dir.mkdir(parents=True, exist_ok=True)
    raw_dir = output_dir / "raw" / record["run_id"]
    raw_dir.mkdir(parents=True, exist_ok=True)
    copied: dict[str, str] = {}
    for name, source in raw_files.items():
        if not source.is_file():
            continue
        target = raw_dir / name
        if source.resolve() != target.resolve():
            shutil.copy2(source, target)
        copied[name] = str(target)
    record["raw_files"] = copied
    json_path = output_dir / "part1-real-llm.json"
    csv_path = output_dir / "part1-real-llm.csv"
    json_path.write_text(
        json.dumps(record, indent=2, sort_keys=True, default=str) + "\n",
        encoding="utf-8",
    )
    with csv_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerow(_csv_row(record))
    return {"json": str(json_path), "csv": str(csv_path), "raw_dir": str(raw_dir)}


def _run_worker_and_cli(args: argparse.Namespace) -> dict[str, Any]:
    load_dotenv(_REPO_ROOT / ".env")
    address = args.address or os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
    run_id = args.run_id or (
        f"real-llm-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-"
        f"{uuid.uuid4().hex[:6]}"
    )
    output_dir = Path(args.output_dir)
    raw_dir = output_dir / "raw" / run_id
    raw_dir.mkdir(parents=True, exist_ok=True)
    storage_root = Path(args.storage_root).expanduser().resolve()
    reports_dir = storage_root
    publications_db = reports_dir / "publications.db"
    publications_dir = reports_dir / "publications"
    worker_log_path = raw_dir / "worker.log"
    idempotency_key = args.idempotency_key or f"part1-real-llm-{run_id}"
    tenant = args.tenant
    question = args.question
    deadline_seconds = args.deadline_seconds
    max_steps = args.max_steps
    model = os.getenv("MODEL", "<unset>")
    llm_url = os.getenv("LLM_URL", "")
    llm_url_host = urlparse(llm_url).netloc if llm_url else None
    openviking_url = os.getenv("OPENVIKING_URL", "")

    env = os.environ.copy()
    env["TEMPORAL_ADDRESS"] = address
    env["REPORTS_DIR"] = str(reports_dir)
    env["PUBLICATIONS_DB"] = str(publications_db)
    env["PUBLICATIONS_DIR"] = str(publications_dir)
    env["PYTHONUNBUFFERED"] = "1"
    env.setdefault("LOG_LEVEL", "INFO")

    worker = subprocess.Popen(
        [sys.executable, "-m", "openviking_agent.temporal.worker"],
        cwd=str(_REPO_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
        encoding="utf-8",
        errors="replace",
    )
    reader = _WorkerLogReader(worker, worker_log_path)
    create_output = ""
    status_polls: list[dict[str, Any]] = []
    final_status_output = ""
    job_id = ""
    create_metadata: dict[str, str] = {}
    started_at_utc = ""
    started_monotonic = 0.0
    completed_at_utc = ""
    completed_monotonic = 0.0
    terminal_seen = False
    error_message: str | None = None
    try:
        if not reader.wait_ready(timeout=60):
            raise RuntimeError(
                "production Worker did not report readiness within 60s"
            )
        if worker.poll() is not None:
            raise RuntimeError(
                f"production Worker exited early with {worker.returncode}"
            )
        create_cmd = [
            sys.executable,
            "-m",
            "openviking_agent.temporal.starter",
            "create",
            question,
            "--tenant",
            tenant,
            "--idempotency-key",
            idempotency_key,
            "--deadline-seconds",
            str(deadline_seconds),
            "--max-steps",
            str(max_steps),
        ]
        started_at_utc = _utc_now()
        started_monotonic = time.monotonic()
        create_proc = subprocess.run(
            create_cmd,
            cwd=str(_REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        create_output = create_proc.stdout + create_proc.stderr
        (raw_dir / "create.txt").write_text(create_output, encoding="utf-8")
        if create_proc.returncode != 0:
            raise RuntimeError(
                f"starter create failed: {create_output.strip()}"
            )
        create_metadata = _parse_key_values(create_proc.stdout)
        job_id = create_metadata.get("job_id", "")
        if not job_id:
            raise RuntimeError("starter create did not print a job_id")
        status_cmd = [
            sys.executable,
            "-m",
            "openviking_agent.temporal.starter",
            "status",
            job_id,
        ]
        deadline = time.monotonic() + args.timeout
        while True:
            status_proc = subprocess.run(
                status_cmd,
                cwd=str(_REPO_ROOT),
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            status_polls.append(
                {
                    "at_utc": _utc_now(),
                    "returncode": status_proc.returncode,
                    "stdout": status_proc.stdout,
                    "stderr": status_proc.stderr,
                }
            )
            final_status_output = status_proc.stdout + status_proc.stderr
            if _is_terminal_status(status_proc.stdout):
                terminal_seen = True
                break
            if status_proc.returncode != 0 and (
                "workflow execution" in final_status_output
                or "could not fetch terminal result" in final_status_output
            ):
                break
            if time.monotonic() >= deadline:
                break
            time.sleep(2.0)
        completed_at_utc = _utc_now()
        completed_monotonic = time.monotonic()
    except Exception as exc:  # noqa: BLE001 - record the real failure
        error_message = redact(f"{type(exc).__name__}: {exc}")
        completed_at_utc = completed_at_utc or _utc_now()
        completed_monotonic = completed_monotonic or time.monotonic()
    finally:
        if worker.poll() is None:
            worker.terminate()
            try:
                worker.wait(timeout=15)
            except subprocess.TimeoutExpired:
                worker.kill()
                worker.wait(timeout=15)
        reader.join(timeout=5.0)
    return {
        "address": address,
        "run_id": run_id,
        "raw_dir": raw_dir,
        "storage_root": storage_root,
        "reports_dir": reports_dir,
        "publications_db": publications_db,
        "publications_dir": publications_dir,
        "worker_log_path": worker_log_path,
        "idempotency_key": idempotency_key,
        "tenant": tenant,
        "question": question,
        "model": model,
        "llm_url_host": llm_url_host,
        "openviking_url": openviking_url,
        "status_polls": status_polls,
        "final_status_output": final_status_output,
        "job_id": job_id,
        "create_metadata": create_metadata,
        "started_at_utc": started_at_utc,
        "started_monotonic": started_monotonic,
        "completed_at_utc": completed_at_utc,
        "completed_monotonic": completed_monotonic,
        "terminal_seen": terminal_seen,
        "error_message": error_message,
    }


async def run_real_job(args: argparse.Namespace) -> dict[str, Any]:
    state = await asyncio.to_thread(_run_worker_and_cli, args)
    address = state["address"]
    run_id = state["run_id"]
    raw_dir = state["raw_dir"]
    storage_root = state["storage_root"]
    reports_dir = state["reports_dir"]
    publications_db = state["publications_db"]
    publications_dir = state["publications_dir"]
    worker_log_path = state["worker_log_path"]
    idempotency_key = state["idempotency_key"]
    tenant = state["tenant"]
    question = state["question"]
    model = state["model"]
    llm_url_host = state["llm_url_host"]
    openviking_url = state["openviking_url"]
    status_polls = state["status_polls"]
    final_status_output = state["final_status_output"]
    job_id = state["job_id"]
    create_metadata = state["create_metadata"]
    started_at_utc = state["started_at_utc"]
    started_monotonic = state["started_monotonic"]
    completed_at_utc = state["completed_at_utc"]
    completed_monotonic = state["completed_monotonic"]
    terminal_seen = state["terminal_seen"]
    error_message = state["error_message"]
    result: Any = None
    history: list[Any] = []
    workflow_identity: dict[str, Any] = {}
    if job_id:
        try:
            client = await Client.connect(address)
            handle = client.get_workflow_handle(job_id, result_type=JobResult)
            description = await handle.describe()
            start_time = getattr(description, "start_time", None)
            close_time = getattr(description, "close_time", None)
            status_value = getattr(description, "status", None)
            workflow_identity = {
                "workflow_id": getattr(description, "id", None),
                "run_id": getattr(description, "run_id", None),
                "start_time_utc": start_time.isoformat() if start_time else None,
                "close_time_utc": close_time.isoformat() if close_time else None,
                "workflow_status": (
                    getattr(status_value, "name", str(status_value))
                    if status_value is not None
                    else None
                ),
            }
            if terminal_seen:
                try:
                    result = await handle.result()
                except WorkflowFailureError as exc:
                    error_message = error_message or redact(
                        f"WorkflowFailureError: {exc.cause}"
                    )
            history = await fault_harness.fetch_history_events(handle)
        except Exception as exc:  # noqa: BLE001 - record the real failure
            error_message = error_message or redact(
                f"{type(exc).__name__}: {exc}"
            )

    events = _parse_worker_events(worker_log_path, job_id) if job_id else []
    (raw_dir / "worker-events.jsonl").write_text(
        "".join(
            json.dumps(event, sort_keys=True, default=str) + "\n"
            for event in events
        ),
        encoding="utf-8",
    )
    if history:
        _write_history(raw_dir / "history.json", history)
    history_records = _history_records(history) if history else []
    activity_attempts: dict[str, int] = {}
    repeated: dict[str, int] = {}
    for entry in history_records:
        if entry.get("event") != "started":
            continue
        activity = entry.get("activity_type") or "unknown"
        activity_attempts[activity] = activity_attempts.get(activity, 0) + 1
        if (entry.get("attempt") or 1) > 1:
            repeated[activity] = repeated.get(activity, 0) + 1
    activity_attempts = dict(sorted(activity_attempts.items()))
    repeated = dict(sorted(repeated.items()))
    key = f"{job_id}:publish:final" if job_id else ""
    publication = (
        _publication_verification(storage_root, key, result) if job_id else {}
    )
    usage = _summarize_usage(events)
    status = getattr(result, "status", None) if result else None
    if status is None:
        status = "ERROR" if error_message else "UNKNOWN"
    steps_completed = getattr(result, "steps_completed", None) if result else None
    duration = (
        completed_monotonic - started_monotonic
        if started_monotonic and completed_monotonic
        else None
    )
    (raw_dir / "status-final.txt").write_text(
        final_status_output, encoding="utf-8"
    )
    (raw_dir / "status-polls.json").write_text(
        json.dumps(status_polls, indent=2, sort_keys=True, default=str) + "\n",
        encoding="utf-8",
    )
    scan_paths = [
        worker_log_path,
        raw_dir / "worker-events.jsonl",
        raw_dir / "history.json",
        raw_dir / "create.txt",
        raw_dir / "status-final.txt",
        raw_dir / "status-polls.json",
    ]
    if publication.get("report_path"):
        scan_paths.append(Path(publication["report_path"]))
    if publication.get("artifact_path"):
        scan_paths.append(Path(publication["artifact_path"]))
    secret_scan = _secret_scan(os.getenv("LLM_API_KEY"), scan_paths)
    return {
        "run_id": run_id,
        "simulated": False,
        "model": model,
        "llm_url_host": llm_url_host,
        "openviking_url": openviking_url,
        "question": question,
        "tenant_id": tenant,
        "idempotency_key": idempotency_key,
        "job_id": job_id,
        "workflow_id": workflow_identity.get("workflow_id"),
        "workflow_run_id": workflow_identity.get("run_id"),
        "task_queue": "openviking-agent-jobs",
        "address": address,
        "storage_root": str(storage_root),
        "reports_dir": str(reports_dir),
        "publications_db": str(publications_db),
        "publications_dir": str(publications_dir),
        "started_at_utc": started_at_utc,
        "completed_at_utc": completed_at_utc,
        "completion_duration_monotonic_seconds": (
            round(duration, 3) if duration is not None else None
        ),
        "workflow_started_at_utc": workflow_identity.get("start_time_utc"),
        "workflow_closed_at_utc": workflow_identity.get("close_time_utc"),
        "workflow_status": workflow_identity.get("workflow_status"),
        "status": status,
        "steps_completed": steps_completed,
        "error": error_message,
        "create_metadata": create_metadata,
        "activity_attempts": activity_attempts,
        "repeated_computations": repeated,
        "token_usage": usage,
        "monetary_cost": {"status": "not reported (pricing unknown)"},
        "publication": publication,
        "history_evidence": history_records,
        "secret_scan": secret_scan,
        "notes": (
            "Real-model run against the configured model and the existing"
            " OpenViking corpus; no failure was injected. Simulated failure"
            " scenarios are reported separately in part1-runs.json."
        ),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--address",
        default=None,
        help="Temporal address (default: TEMPORAL_ADDRESS or localhost:7233).",
    )
    parser.add_argument(
        "--output-dir",
        default="docs/measurements",
        help="Directory for raw measurements (default: docs/measurements).",
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Run id (default: real-llm-<UTC timestamp>-<short uuid>).",
    )
    parser.add_argument(
        "--tenant",
        default=DEFAULT_TENANT,
        help=f"Tenant id (default: {DEFAULT_TENANT}).",
    )
    parser.add_argument(
        "--question",
        default=DEFAULT_QUESTION,
        help="Question for the real-LLM job.",
    )
    parser.add_argument(
        "--idempotency-key",
        default=None,
        help="Stable idempotency key (default: part1-real-llm-<run-id>).",
    )
    parser.add_argument(
        "--deadline-seconds",
        type=int,
        default=DEFAULT_DEADLINE_SECONDS,
        help=f"Job deadline in seconds (default: {DEFAULT_DEADLINE_SECONDS}).",
    )
    parser.add_argument(
        "--max-steps",
        type=int,
        default=DEFAULT_MAX_STEPS,
        help=f"Maximum agent steps (default: {DEFAULT_MAX_STEPS}).",
    )
    parser.add_argument(
        "--storage-root",
        default=str(_REPO_ROOT / "reports" / "part1-real-llm"),
        help=(
            "Persistent storage root for the real run (default: "
            "<repo>/reports/part1-real-llm)."
        ),
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT_SECONDS,
        help=(
            "Seconds to wait for a terminal status (default: "
            f"{DEFAULT_TIMEOUT_SECONDS})."
        ),
    )
    args = parser.parse_args(argv)
    record = asyncio.run(run_real_job(args))
    output_dir = Path(args.output_dir)
    raw_dir = output_dir / "raw" / record["run_id"]
    raw_files = {
        "worker.log": raw_dir / "worker.log",
        "worker-events.jsonl": raw_dir / "worker-events.jsonl",
        "history.json": raw_dir / "history.json",
        "create.txt": raw_dir / "create.txt",
        "status-final.txt": raw_dir / "status-final.txt",
        "status-polls.json": raw_dir / "status-polls.json",
    }
    publication = record.get("publication", {})
    if publication.get("report_path"):
        raw_files["report.md"] = Path(publication["report_path"])
    if publication.get("artifact_path"):
        raw_files["publication.json"] = Path(publication["artifact_path"])
    written = _write_outputs(output_dir, record, raw_files)
    summary = {
        "run_id": record["run_id"],
        "simulated": record["simulated"],
        "model": record["model"],
        "job_id": record["job_id"],
        "status": record["status"],
        "steps_completed": record["steps_completed"],
        "completion_duration_monotonic_seconds": record[
            "completion_duration_monotonic_seconds"
        ],
        "activity_attempts": record["activity_attempts"],
        "token_usage": record["token_usage"],
        "publication": {
            "rows": publication.get("rows"),
            "rows_for_key": publication.get("rows_for_key"),
            "duplicate_logical_publications": publication.get(
                "duplicate_logical_publications"
            ),
            "artifacts": publication.get("artifacts"),
            "publication_id": publication.get("publication_id"),
            "report_path": publication.get("report_path"),
            "artifact_path": publication.get("artifact_path"),
        },
        "secret_scan": record["secret_scan"],
        "raw_outputs": written,
    }
    print(json.dumps(summary, indent=2, sort_keys=True, default=str))
    return (
        0
        if record["status"] == "SUCCEEDED"
        and record["secret_scan"]["passed"]
        else 1
    )


if __name__ == "__main__":
    raise SystemExit(main())



