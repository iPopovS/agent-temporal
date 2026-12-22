"""Part 2 experiment runner against the running Temporal Server.

Runs every Part 2 scenario with deterministic simulated Activities (no real
LLM, API key or OpenViking corpus) and records the Part 2 metrics:

1. ``approval_on_time`` -- the approval arrives on time; the job continues and
   completes (``SUCCEEDED``).
2. ``approval_missing_timeout`` -- the approval does not arrive; the job times
   out at its deadline (``TIMED_OUT`` / ``deadline_expired``).
3. ``duplicate_event`` -- the same ``event_id`` is delivered twice; the
   duplicate is rejected and no second transition or publication occurs.
4. ``late_approval_after_cancel`` and ``late_approval_after_timeout`` -- an
   approval after cancellation or timeout is rejected and the terminal state
   does not change.
5. ``race_approval_cancel_completion`` -- approval, cancellation and step
   completion occur almost simultaneously; the documented race-resolution rule
   resolves the outcome to ``CANCELLED``.
6. ``worker_restart_while_waiting`` -- a real ``worker_process.py`` Worker is
   hard-killed while waiting and a replacement Worker starts on the same task
   queue; the wait state, deadline and correlation are preserved and the job
   resumes after the normal approval event.

Additional cancellation-timing runs (``cancel_while_queued``,
``cancel_while_running``, ``cancel_while_waiting``) measure the time until
processing actually stops after a cancellation request.

This script connects to the already-running Temporal Server (``--address`` /
``TEMPORAL_ADDRESS``, default ``localhost:7233``); it does **not** start another
Temporal deployment. Scenarios 1-5 and the cancellation runs use in-process
Workers connected to that server; scenario 6 uses real subprocess Workers
(``tests/temporal/worker_process.py``). Each repetition uses its own task queue
and isolated temporary storage for ``REPORTS_DIR``/``PUBLICATIONS_DB``/
``PUBLICATIONS_DIR``.

Measurement points
------------------
* Event receipt -> state transition latency: the Workflow ``event_received``
  log record timestamp (UTC, emitted inside ``submit_event`` when the update
  handler processes the event) to the Workflow ``state_transition`` log record
  timestamp (UTC, emitted by ``_transition`` when the Workflow applies the
  ``WAITING_EVENT -> RUNNING``/``FAILED`` transition after the durable wait
  resumes). Both timestamps are taken in the same Worker process.
* Cancellation stop time: start = immediately before
  ``WorkflowHandle.cancel(reason=...)``; end = the last harness Activity record
  at or after the request (processing stopped) and the execution close time.
  The cancellation boundary is the ``WorkflowExecutionCancelRequested`` history
  event; the Workflow observes it at the pending ``await`` and stops launching
  new steps.

All measurements are deterministic and simulated: wall-clock timings are real,
but no real LLM/API call or token consumption is measured. Token usage is
``not applicable (simulated)`` and monetary cost is ``not reported (pricing
unknown)``. Raw measurements are written as JSON/CSV under ``--output-dir``
(default ``docs/measurements``) with per-run event logs, history summaries and
Workflow log lines.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import csv
import dataclasses
import json
import logging
import math
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections.abc import Awaitable, Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import fault_harness
from temporalio.client import (
    Client,
    WorkflowExecutionStatus,
    WorkflowFailureError,
)
from temporalio.exceptions import is_cancelled_exception
from temporalio.service import RPCError
from temporalio.worker import Worker

from openviking_agent.temporal.models import (
    DECISION_APPROVED,
    ERROR_CANCELLED,
    ERROR_DEADLINE_EXPIRED,
    EVENT_APPROVAL_RESPONSE,
    STATUS_CANCELLED,
    STATUS_FAILED,
    STATUS_QUEUED,
    STATUS_RUNNING,
    STATUS_SUCCEEDED,
    STATUS_TIMED_OUT,
    STATUS_WAITING_EVENT,
    ApprovalEvent,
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

# Rejected event reasons that represent an invalid state transition attempt
# (as opposed to a duplicate delivery or a late event after a terminal state).
INVALID_TRANSITION_REASONS = frozenset(
    {
        "not_initialized",
        "job_id_mismatch",
        "deadline_expired",
        "not_waiting_for_approval",
        "unsupported_event_type",
        "approval_id_mismatch",
        "invalid_decision",
    }
)

LATENCY_MEASUREMENT_POINTS = {
    "event_receipt": (
        "Workflow log event_received record timestamp (UTC, record.created), "
        "emitted inside submit_event when the update handler processes the event"
    ),
    "state_transition": (
        "Workflow log state_transition record timestamp (UTC, record.created), "
        "emitted by _transition when the Workflow applies the "
        "WAITING_EVENT -> RUNNING/FAILED transition after the durable wait resumes"
    ),
}

CLIENT_LATENCY_MEASUREMENT_POINTS = {
    "event_submission": (
        "client-side UTC timestamp immediately before "
        "WorkflowHandle.execute_update(submit_event, event)"
    ),
    "state_transition": LATENCY_MEASUREMENT_POINTS["state_transition"],
}

CANCELLATION_MEASUREMENT_POINTS = {
    "start": (
        "immediately before WorkflowHandle.cancel(reason=...) (client-side UTC "
        "timestamp); the cancellation boundary is the "
        "WorkflowExecutionCancelRequested history event"
    ),
    "stop": (
        "last harness Activity record timestamp at or after the cancel request "
        "(processing stopped); no Activity record after the request means "
        "processing stopped at the request"
    ),
    "close": (
        "when the experiment observes the execution closed after the cancel "
        "request (client-side UTC timestamp)"
    ),
}


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _epoch_utc(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, UTC).isoformat()


def _percentile(values: list[float], percentile: float) -> float | None:
    """Nearest-rank percentile (deterministic, no interpolation)."""
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return round(ordered[0], 6)
    rank = math.ceil(percentile / 100.0 * len(ordered))
    index = min(max(rank - 1, 0), len(ordered) - 1)
    return round(ordered[index], 6)


def _stats(values: list[float]) -> dict[str, Any]:
    if not values:
        return {"n": 0, "p50": None, "p95": None, "min": None, "max": None}
    return {
        "n": len(values),
        "p50": _percentile(values, 50),
        "p95": _percentile(values, 95),
        "min": round(min(values), 6),
        "max": round(max(values), 6),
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


def _write_workflow_logs(path: Path, records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        json.dumps(record, sort_keys=True, default=str) for record in records
    ]
    path.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")



def _parse_workflow_log_file(path: Path) -> list[dict[str, Any]]:
    """Parse ``<created> <json>`` lines written by ``worker_process.py``."""
    records: list[dict[str, Any]] = []
    if not path.is_file():
        return records
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        created_text, _, message = line.partition(" ")
        try:
            created = float(created_text)
            payload = json.loads(message)
        except (ValueError, json.JSONDecodeError):
            continue
        records.append(
            {
                "created": created,
                "created_at_utc": _epoch_utc(created),
                "payload": payload,
            }
        )
    return records


class WorkflowLogCapture(logging.Handler):
    """Capture structured Workflow log records with their UTC timestamps."""

    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.records: list[dict[str, Any]] = []
        self._lock = threading.Lock()

    def emit(self, record: logging.LogRecord) -> None:
        try:
            payload = json.loads(record.getMessage())
        except (json.JSONDecodeError, TypeError):
            return
        with self._lock:
            self.records.append(
                {
                    "created": record.created,
                    "created_at_utc": _epoch_utc(record.created),
                    "payload": payload,
                }
            )


@contextlib.contextmanager
def _capture_workflow_logs() -> Iterator[WorkflowLogCapture]:
    capture = WorkflowLogCapture()
    logger = logging.getLogger("temporalio.workflow")
    previous_level = logger.level
    logger.setLevel(logging.INFO)
    logger.addHandler(capture)
    try:
        yield capture
    finally:
        logger.removeHandler(capture)
        logger.setLevel(previous_level)


@contextlib.contextmanager
def _isolated_storage(storage_root: Path) -> Iterator[Path]:
    reports = storage_root / "reports"
    keys = ("REPORTS_DIR", "PUBLICATIONS_DB", "PUBLICATIONS_DIR")
    previous = {key: os.environ.get(key) for key in keys}
    os.environ["REPORTS_DIR"] = str(reports)
    os.environ["PUBLICATIONS_DB"] = str(reports / "publications.db")
    os.environ["PUBLICATIONS_DIR"] = str(reports / "publications")
    try:
        yield reports
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


async def _kill(process: subprocess.Popen | None) -> None:
    if process is not None and process.poll() is None:
        process.kill()
        await asyncio.to_thread(process.wait, 15)


def _spawn_worker(
    *,
    address: str,
    task_queue: str,
    storage_root: Path,
    config_path: Path,
    label: str,
    ready_file: Path,
    log_file: Path,
) -> subprocess.Popen:
    return fault_harness.spawn_worker_process(
        address=address,
        task_queue=task_queue,
        storage_root=storage_root,
        config_path=config_path,
        label=label,
        ready_file=ready_file,
        log_file=log_file,
    )


async def _wait_ready(
    ready_file: Path, process: subprocess.Popen, *, description: str
) -> None:
    def ready() -> bool:
        if process.poll() is not None:
            raise RuntimeError(
                f"{description}: worker process exited with {process.returncode}"
            )
        return ready_file.is_file()

    await fault_harness.wait_until(ready, timeout=60, description=description)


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



def _approval_scripts(job_id: str) -> fault_harness.DecisionScripts:
    return fault_harness.DecisionScripts(
        [
            fault_harness.DecisionScript(
                job_id=job_id,
                step_number=0,
                action=fault_harness.SCRIPT_REQUEST_APPROVAL,
                report="Draft report body",
            )
        ]
    )


def _approval_event(
    job_id: str,
    approval_id: str,
    *,
    event_id: str = "approval-1",
    decision: str = DECISION_APPROVED,
    event_type: str = EVENT_APPROVAL_RESPONSE,
    reason: str | None = None,
) -> ApprovalEvent:
    return ApprovalEvent(
        event_id=event_id,
        job_id=job_id,
        event_type=event_type,
        approval_id=approval_id,
        decision=decision,
        reason=reason,
    )


async def _wait_for_status(handle: Any, status: str, timeout: float = 60.0):
    async def predicate():
        state = await handle.query(AgentJobWorkflow.get_state)
        return state if state.status == status else None

    return await fault_harness.wait_until(
        predicate, timeout=timeout, description=f"status {status}"
    )


async def _wait_for_activity(
    harness: fault_harness.Harness,
    activity: str,
    step_number: int,
    timeout: float = 60.0,
) -> None:
    await fault_harness.wait_until(
        lambda: fault_harness.filter_records(
            harness.recorder.events,
            event="started",
            activity=activity,
            step_number=step_number,
        ),
        timeout=timeout,
        description=f"{activity} step {step_number} started",
    )


async def _await_cancelled(handle: Any, timeout: float = 60.0) -> Any:
    """Wait for a cancelled execution and return the WorkflowFailureError."""
    try:
        await asyncio.wait_for(handle.result(), timeout=timeout)
    except WorkflowFailureError as exc:
        return exc
    return None


def _latency_observations(
    log_records: list[dict[str, Any]],
    ledger: fault_harness.EventLedger | None = None,
) -> list[dict[str, Any]]:
    """Pair accepted event_received logs with the next WAITING_EVENT transition."""
    submitted = {
        record.event_id: record.submitted_at
        for record in (ledger.accepted if ledger is not None else [])
    }
    observations: list[dict[str, Any]] = []
    pending: dict[str, Any] | None = None
    for record in log_records:
        payload = record.get("payload", {})
        event = payload.get("event")
        if event == "event_received" and payload.get("accepted") is True:
            pending = record
        elif (
            event == "state_transition"
            and pending is not None
            and payload.get("from_status") == STATUS_WAITING_EVENT
            and payload.get("to_status") in (STATUS_RUNNING, STATUS_FAILED)
        ):
            event_id = pending["payload"].get("event_id")
            submitted_at = submitted.get(event_id)
            observation: dict[str, Any] = {
                "event_id": event_id,
                "event_received_at_utc": pending["created_at_utc"],
                "state_transition_at_utc": record["created_at_utc"],
                "latency_seconds": round(
                    record["created"] - pending["created"], 6
                ),
                "from_status": payload.get("from_status"),
                "to_status": payload.get("to_status"),
                "transition_reason": payload.get("reason"),
            }
            if submitted_at is not None:
                observation["event_submitted_at_utc"] = _epoch_utc(submitted_at)
                observation["client_latency_seconds"] = round(
                    record["created"] - submitted_at, 6
                )
            observations.append(observation)
            pending = None
    return observations


def _terminal_state_changes(log_records: list[dict[str, Any]]) -> int:
    """Count state_transition logs after the first job_finished log."""
    finished_index: int | None = None
    for index, record in enumerate(log_records):
        if record.get("payload", {}).get("event") == "job_finished":
            finished_index = index
            break
    if finished_index is None:
        return 0
    return sum(
        1
        for record in log_records[finished_index + 1 :]
        if record.get("payload", {}).get("event") == "state_transition"
    )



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
        "status": "not applicable (simulated)",
        "input_tokens": None,
        "output_tokens": None,
        "total_tokens": None,
        "calls_with_usage": 0,
        "calls_without_usage": attempts.get("decide_next_action", 0),
    }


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



def _configuration() -> dict[str, Any]:
    return {
        "simulated": True,
        "job_defaults": {
            "tenant_id": "tenant-test",
            "question": "Who is the individual?",
            "deadline_seconds": 120.0,
            "max_steps": 16,
            "priority": 0,
            "require_approval": True,
            "document_ids": [],
        },
        "task_queue_prefix": "exp-p2-",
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
        "latency_measurement_points": LATENCY_MEASUREMENT_POINTS,
        "client_latency_measurement_points": CLIENT_LATENCY_MEASUREMENT_POINTS,
        "cancellation_measurement_points": CANCELLATION_MEASUREMENT_POINTS,
        "token_usage": "not applicable (simulated)",
        "monetary_cost": "not reported (pricing unknown)",
    }


def _event_counts(ledger: fault_harness.EventLedger) -> dict[str, Any]:
    reasons = ledger.reasons()
    invalid = sum(
        count
        for reason, count in reasons.items()
        if reason in INVALID_TRANSITION_REASONS
    )
    return {
        "submitted": len(ledger.events),
        "accepted": len(ledger.accepted),
        "duplicate": len(ledger.duplicates),
        "late": len(ledger.late),
        "invalid_state_transitions": invalid,
        "rejected_by_reason": {
            reason: count
            for reason, count in sorted(reasons.items())
            if reason != "accepted"
        },
    }


def _cancellation_metrics(
    probe: fault_harness.CancellationProbe,
    history: list[Any],
) -> dict[str, Any]:
    names = fault_harness.history_event_names(history)
    return {
        "requested_at_utc": _epoch_utc(probe.requested_at),
        "stopped_at_utc": (
            _epoch_utc(probe.stopped_at) if probe.stopped_at is not None else None
        ),
        "closed_at_utc": (
            _epoch_utc(probe.closed_at) if probe.closed_at is not None else None
        ),
        "stop_seconds": (
            round(probe.stop_seconds, 6)
            if probe.stop_seconds is not None
            else None
        ),
        "close_seconds": (
            round(probe.close_seconds, 6)
            if probe.close_seconds is not None
            else None
        ),
        "boundary_events": [
            name
            for name in names
            if name
            in (
                "WORKFLOW_EXECUTION_CANCEL_REQUESTED",
                "ACTIVITY_TASK_CANCEL_REQUESTED",
                "WORKFLOW_EXECUTION_CANCELED",
            )
        ],
        "history_event_names": names,
    }



def _logical_attempts(
    records: list[fault_harness.ActivityRecord], job_id: str
) -> dict[str, int]:
    """Count distinct logical Activity invocations (activity, step) started."""
    pairs: set[tuple[str, int | None]] = set()
    for record in fault_harness.filter_records(
        records, event="started", job_id=job_id
    ):
        pairs.add((record.activity, record.step_number))
    counts: dict[str, int] = {}
    for activity, _ in pairs:
        counts[activity] = counts.get(activity, 0) + 1
    return dict(sorted(counts.items()))


def _base_record(
    *,
    run_id: str,
    scenario: str,
    job: Any,
    task_queue: str,
    status: str,
    terminal_reason: str | None,
    started_at_utc: str,
    completed_at_utc: str,
    completion_duration_seconds: float,
    workflow_identity: dict[str, Any],
    ledger: fault_harness.EventLedger,
    log_records: list[dict[str, Any]],
    records: list[fault_harness.ActivityRecord],
    publication: dict[str, Any],
    history: list[Any],
    raw_event_log: Path,
    raw_history: Path,
    raw_workflow_logs: Path,
    cancellation: dict[str, Any] | None = None,
    terminal_state_changes: int | None = None,
    extra_metrics: dict[str, Any] | None = None,
    notes: str = "",
) -> dict[str, Any]:
    attempts = _attempt_counts(records, job.job_id)
    logical = _logical_attempts(records, job.job_id)
    repeated = {
        activity: max(0, attempts.get(activity, 0) - logical.get(activity, 0))
        for activity in sorted(set(attempts) | set(logical))
    }
    event_counts = _event_counts(ledger)
    latency = _latency_observations(log_records, ledger)
    changes = (
        terminal_state_changes
        if terminal_state_changes is not None
        else _terminal_state_changes(log_records)
    )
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
        "status": status,
        "terminal_reason": terminal_reason,
        "event_counts": event_counts,
        "duplicate_events": event_counts["duplicate"],
        "late_events": event_counts["late"],
        "invalid_state_transitions": event_counts["invalid_state_transitions"],
        "terminal_state_changes": changes,
        "event_latency_observations": latency,
        "cancellation": cancellation,
        "activity_attempts": attempts,
        "logical_attempts": logical,
        "repeated_computations": repeated,
        "publication": publication,
        "token_usage": _simulated_token_usage(attempts),
        "monetary_cost": {"status": "not reported (pricing unknown)"},
        "history_evidence": _history_records(history),
        "raw_event_log": str(raw_event_log),
        "raw_history": str(raw_history),
        "raw_workflow_logs": str(raw_workflow_logs),
        "notes": notes,
    }
    if extra_metrics:
        record["metrics"] = extra_metrics
    return record



async def run_approval_on_time(
    client: Client, run_id: str, scenario_dir: Path
) -> dict[str, Any]:
    """Scenario 1: the approval arrives on time; the job continues and completes."""
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    history_path = scenario_dir / "history.json"
    logs_path = scenario_dir / "workflow-logs.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-p2-approval")
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120.0)
    harness = fault_harness.Harness(
        scripts=_approval_scripts(job.job_id),
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    ledger = fault_harness.EventLedger()
    with _isolated_storage(storage_root), _capture_workflow_logs() as capture:
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow],
            activities=fault_harness.build_fake_activities(harness),
            identity="worker-1",
        ):
            started_at = time.time()
            started_monotonic = time.monotonic()
            handle = await client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            await fault_harness.submit_event(
                handle,
                _approval_event(
                    job.job_id, state.approval_id, event_id="approval-1"
                ),
                ledger=ledger,
            )
            result = await asyncio.wait_for(handle.result(), timeout=60)
            completed_at = time.time()
            completed_monotonic = time.monotonic()
            workflow_identity = await _workflow_identity(handle)
            history = await fault_harness.fetch_history_events(handle)
    log_records = list(capture.records)
    _write_history(history_path, history)
    _write_workflow_logs(logs_path, log_records)
    records = fault_harness.read_events(event_log)
    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
    assert result.status == STATUS_SUCCEEDED
    assert result.error is None
    assert result.steps_completed == 2
    assert result.publication is not None
    assert result.publication.duplicate is False
    assert publication["rows"] == 1
    assert publication["rows_for_key"] == 1
    assert publication["artifacts"] == 1
    assert publication["duplicate_logical_publications"] == 0
    assert len(ledger.accepted) == 1
    assert ledger.duplicates == []
    assert ledger.late == []
    return _base_record(
        run_id=run_id,
        scenario="approval_on_time",
        job=job,
        task_queue=task_queue,
        status=result.status,
        terminal_reason=result.error,
        started_at_utc=_epoch_utc(started_at),
        completed_at_utc=_epoch_utc(completed_at),
        completion_duration_seconds=completed_monotonic - started_monotonic,
        workflow_identity=workflow_identity,
        ledger=ledger,
        log_records=log_records,
        records=records,
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=history_path,
        raw_workflow_logs=logs_path,
        notes=(
            SIMULATED_NOTE
            + " Approval arrived on time; the job continued and completed."
        ),
    )



async def run_approval_missing_timeout(
    client: Client, run_id: str, scenario_dir: Path
) -> dict[str, Any]:
    """Scenario 2: the approval does not arrive; the job times out at its deadline."""
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    history_path = scenario_dir / "history.json"
    logs_path = scenario_dir / "workflow-logs.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-p2-timeout")
    job = fault_harness.make_job(require_approval=True, deadline_seconds=1.0)
    harness = fault_harness.Harness(
        scripts=_approval_scripts(job.job_id),
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    ledger = fault_harness.EventLedger()
    with _isolated_storage(storage_root), _capture_workflow_logs() as capture:
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow],
            activities=fault_harness.build_fake_activities(harness),
            identity="worker-1",
        ):
            started_at = time.time()
            started_monotonic = time.monotonic()
            handle = await client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            assert state.approval_id == f"{job.job_id}:approval:0"
            result = await asyncio.wait_for(handle.result(), timeout=60)
            completed_at = time.time()
            completed_monotonic = time.monotonic()
            workflow_identity = await _workflow_identity(handle)
            history = await fault_harness.fetch_history_events(handle)
    log_records = list(capture.records)
    _write_history(history_path, history)
    _write_workflow_logs(logs_path, log_records)
    records = fault_harness.read_events(event_log)
    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
    assert result.status == STATUS_TIMED_OUT
    assert result.error == ERROR_DEADLINE_EXPIRED
    assert result.steps_completed == 0
    assert result.publication is None
    assert publication["rows"] == 0
    assert publication["artifacts"] == 0
    assert ledger.events == []
    return _base_record(
        run_id=run_id,
        scenario="approval_missing_timeout",
        job=job,
        task_queue=task_queue,
        status=result.status,
        terminal_reason=result.error,
        started_at_utc=_epoch_utc(started_at),
        completed_at_utc=_epoch_utc(completed_at),
        completion_duration_seconds=completed_monotonic - started_monotonic,
        workflow_identity=workflow_identity,
        ledger=ledger,
        log_records=log_records,
        records=records,
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=history_path,
        raw_workflow_logs=logs_path,
        notes=(
            SIMULATED_NOTE
            + " No approval arrived; the durable wait timed out at the deadline."
        ),
    )



async def run_duplicate_event(
    client: Client, run_id: str, scenario_dir: Path
) -> dict[str, Any]:
    """Scenario 3: the same event_id is delivered twice; nothing happens twice."""
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    history_path = scenario_dir / "history.json"
    logs_path = scenario_dir / "workflow-logs.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-p2-duplicate")
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120.0)
    plan = fault_harness.FaultPlan(
        rules=(
            fault_harness.FaultRule(
                activity="decide_next_action",
                action=fault_harness.FAULT_SLEEP,
                step_number=1,
                delay_seconds=2.0,
            ),
        )
    )
    harness = fault_harness.Harness(
        scripts=_approval_scripts(job.job_id),
        plan=plan,
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    ledger = fault_harness.EventLedger()
    with _isolated_storage(storage_root), _capture_workflow_logs() as capture:
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow],
            activities=fault_harness.build_fake_activities(harness),
            identity="worker-1",
        ):
            started_at = time.time()
            started_monotonic = time.monotonic()
            handle = await client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            event = _approval_event(
                job.job_id, state.approval_id, event_id="dup-1"
            )
            first = await fault_harness.submit_event(
                handle, event, ledger=ledger
            )
            duplicate = await fault_harness.submit_event(
                handle, event, ledger=ledger
            )
            result = await asyncio.wait_for(handle.result(), timeout=60)
            completed_at = time.time()
            completed_monotonic = time.monotonic()
            workflow_identity = await _workflow_identity(handle)
            history = await fault_harness.fetch_history_events(handle)
    log_records = list(capture.records)
    _write_history(history_path, history)
    _write_workflow_logs(logs_path, log_records)
    records = fault_harness.read_events(event_log)
    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
    assert first.accepted is True
    assert duplicate.accepted is False
    assert duplicate.reason == "duplicate_event"
    assert result.status == STATUS_SUCCEEDED
    assert result.steps_completed == 2
    assert publication["rows"] == 1
    assert publication["rows_for_key"] == 1
    assert publication["artifacts"] == 1
    assert publication["duplicate_logical_publications"] == 0
    assert len(ledger.accepted) == 1
    assert len(ledger.duplicates) == 1
    assert ledger.late == []
    transitions = [
        (r["payload"].get("from_status"), r["payload"].get("to_status"))
        for r in log_records
        if r["payload"].get("event") == "state_transition"
    ]
    assert transitions.count((STATUS_WAITING_EVENT, STATUS_RUNNING)) == 1
    assert transitions.count((STATUS_RUNNING, STATUS_SUCCEEDED)) == 1
    return _base_record(
        run_id=run_id,
        scenario="duplicate_event",
        job=job,
        task_queue=task_queue,
        status=result.status,
        terminal_reason=result.error,
        started_at_utc=_epoch_utc(started_at),
        completed_at_utc=_epoch_utc(completed_at),
        completion_duration_seconds=completed_monotonic - started_monotonic,
        workflow_identity=workflow_identity,
        ledger=ledger,
        log_records=log_records,
        records=records,
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=history_path,
        raw_workflow_logs=logs_path,
        notes=(
            SIMULATED_NOTE
            + " The same event_id was delivered twice; the duplicate was"
            " rejected and no second transition or publication occurred."
        ),
    )





async def run_invalid_transition_events(
    client: Client, run_id: str, scenario_dir: Path
) -> dict[str, Any]:
    """Invalid state transitions are rejected with machine-readable reasons."""
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    history_path = scenario_dir / "history.json"
    logs_path = scenario_dir / "workflow-logs.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-p2-invalid")
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120.0)
    plan = fault_harness.FaultPlan(
        rules=(
            fault_harness.FaultRule(
                activity="decide_next_action",
                action=fault_harness.FAULT_SLEEP,
                step_number=0,
                delay_seconds=2.0,
            ),
        )
    )
    harness = fault_harness.Harness(
        scripts=_approval_scripts(job.job_id),
        plan=plan,
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    ledger = fault_harness.EventLedger()
    with _isolated_storage(storage_root), _capture_workflow_logs() as capture:
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow],
            activities=fault_harness.build_fake_activities(harness),
            identity="worker-1",
        ):
            started_at = time.time()
            started_monotonic = time.monotonic()
            handle = await client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            await _wait_for_activity(harness, "decide_next_action", 0)
            running = await handle.query(AgentJobWorkflow.get_state)
            assert running.status == STATUS_RUNNING
            rejected_running = await fault_harness.submit_event(
                handle,
                _approval_event(
                    job.job_id,
                    f"{job.job_id}:approval:0",
                    event_id="e-running",
                ),
                ledger=ledger,
            )
            assert (
                rejected_running.accepted,
                rejected_running.reason,
                rejected_running.status,
            ) == (False, "not_waiting_for_approval", STATUS_RUNNING)
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            approval_id = state.approval_id
            cases = [
                (
                    _approval_event(
                        "other-job", approval_id, event_id="e-job"
                    ),
                    "job_id_mismatch",
                ),
                (
                    _approval_event(
                        job.job_id,
                        approval_id,
                        event_id="e-type",
                        event_type="OTHER",
                    ),
                    "unsupported_event_type",
                ),
                (
                    _approval_event(
                        job.job_id, "wrong-approval", event_id="e-approval"
                    ),
                    "approval_id_mismatch",
                ),
                (
                    _approval_event(
                        job.job_id,
                        approval_id,
                        event_id="e-decision",
                        decision="MAYBE",
                    ),
                    "invalid_decision",
                ),
            ]
            for event, reason in cases:
                record = await fault_harness.submit_event(
                    handle, event, ledger=ledger
                )
                assert record.accepted is False
                assert record.reason == reason
                assert record.status == STATUS_WAITING_EVENT
            accepted = await fault_harness.submit_event(
                handle,
                _approval_event(job.job_id, approval_id, event_id="e-ok"),
                ledger=ledger,
            )
            assert accepted.accepted is True
            result = await asyncio.wait_for(handle.result(), timeout=60)
            late = await fault_harness.submit_event(
                handle,
                _approval_event(job.job_id, approval_id, event_id="e-late"),
                ledger=ledger,
            )
            result_again = await handle.result()
            completed_at = time.time()
            completed_monotonic = time.monotonic()
            workflow_identity = await _workflow_identity(handle)
            history = await fault_harness.fetch_history_events(handle)
            records = list(harness.recorder.events)
    log_records = list(capture.records)
    _write_history(history_path, history)
    _write_workflow_logs(logs_path, log_records)
    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
    assert result.status == STATUS_SUCCEEDED
    assert result_again.status == STATUS_SUCCEEDED
    assert late.late is True
    assert len(ledger.accepted) == 1
    assert len(ledger.late) == 1
    assert publication["rows"] == 1
    assert publication["duplicate_logical_publications"] == 0
    assert _terminal_state_changes(log_records) == 0
    return _base_record(
        run_id=run_id,
        scenario="invalid_transition_events",
        job=job,
        task_queue=task_queue,
        status=result.status,
        terminal_reason=result.error,
        started_at_utc=_epoch_utc(started_at),
        completed_at_utc=_epoch_utc(completed_at),
        completion_duration_seconds=completed_monotonic - started_monotonic,
        workflow_identity=workflow_identity,
        ledger=ledger,
        log_records=log_records,
        records=records,
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=history_path,
        raw_workflow_logs=logs_path,
        terminal_state_changes=0,
        notes=(
            SIMULATED_NOTE
            + " Events in inappropriate states were rejected with"
            " machine-readable reasons; the terminal state did not change."
        ),
    )




async def run_late_approval_after_cancel(
    client: Client, run_id: str, scenario_dir: Path
) -> dict[str, Any]:
    """Scenario 4a: an approval after cancellation is rejected; terminal unchanged."""
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    history_path = scenario_dir / "history.json"
    logs_path = scenario_dir / "workflow-logs.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-p2-late-cancel")
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120.0)
    harness = fault_harness.Harness(
        scripts=_approval_scripts(job.job_id),
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    ledger = fault_harness.EventLedger()
    probe = fault_harness.CancellationProbe(reason="cancel before approval")
    with _isolated_storage(storage_root), _capture_workflow_logs() as capture:
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow],
            activities=fault_harness.build_fake_activities(harness),
            identity="worker-1",
        ):
            started_at = time.time()
            started_monotonic = time.monotonic()
            handle = await client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            approval_id = state.approval_id
            await probe.request(handle)
            exc = await _await_cancelled(handle)
            probe.observe_closed()
            description = await handle.describe()
            late = await fault_harness.submit_event(
                handle,
                _approval_event(
                    job.job_id, approval_id, event_id="late-1"
                ),
                ledger=ledger,
            )
            description_after = await handle.describe()
            completed_at = time.time()
            completed_monotonic = time.monotonic()
            workflow_identity = await _workflow_identity(handle)
            history = await fault_harness.fetch_history_events(handle)
            records = list(harness.recorder.events)
    probe.observe_stop(records)
    log_records = list(capture.records)
    _write_history(history_path, history)
    _write_workflow_logs(logs_path, log_records)
    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
    assert exc is not None
    assert is_cancelled_exception(exc.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED
    assert description_after.status == WorkflowExecutionStatus.CANCELED
    assert late.late is True
    assert ledger.accepted == []
    assert publication["rows"] == 0
    assert publication["artifacts"] == 0
    assert _terminal_state_changes(log_records) == 0
    return _base_record(
        run_id=run_id,
        scenario="late_approval_after_cancel",
        job=job,
        task_queue=task_queue,
        status=STATUS_CANCELLED,
        terminal_reason=ERROR_CANCELLED,
        started_at_utc=_epoch_utc(started_at),
        completed_at_utc=_epoch_utc(completed_at),
        completion_duration_seconds=completed_monotonic - started_monotonic,
        workflow_identity=workflow_identity,
        ledger=ledger,
        log_records=log_records,
        records=records,
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=history_path,
        raw_workflow_logs=logs_path,
        cancellation=_cancellation_metrics(probe, history),
        terminal_state_changes=0,
        notes=(
            SIMULATED_NOTE
            + " The job was cancelled while waiting; the late approval was"
            " rejected and the terminal state did not change."
        ),
    )



async def run_late_approval_after_timeout(
    client: Client, run_id: str, scenario_dir: Path
) -> dict[str, Any]:
    """Scenario 4b: an approval after the deadline is rejected; terminal unchanged."""
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    history_path = scenario_dir / "history.json"
    logs_path = scenario_dir / "workflow-logs.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-p2-late-timeout")
    job = fault_harness.make_job(require_approval=True, deadline_seconds=1.0)
    harness = fault_harness.Harness(
        scripts=_approval_scripts(job.job_id),
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    ledger = fault_harness.EventLedger()
    with _isolated_storage(storage_root), _capture_workflow_logs() as capture:
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow],
            activities=fault_harness.build_fake_activities(harness),
            identity="worker-1",
        ):
            started_at = time.time()
            started_monotonic = time.monotonic()
            handle = await client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            approval_id = state.approval_id
            result = await asyncio.wait_for(handle.result(), timeout=60)
            late = await fault_harness.submit_event(
                handle,
                _approval_event(
                    job.job_id, approval_id, event_id="late-timeout"
                ),
                ledger=ledger,
            )
            result_again = await handle.result()
            description = await handle.describe()
            completed_at = time.time()
            completed_monotonic = time.monotonic()
            workflow_identity = await _workflow_identity(handle)
            history = await fault_harness.fetch_history_events(handle)
            records = list(harness.recorder.events)
    log_records = list(capture.records)
    _write_history(history_path, history)
    _write_workflow_logs(logs_path, log_records)
    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
    assert result.status == STATUS_TIMED_OUT
    assert result.error == ERROR_DEADLINE_EXPIRED
    assert result_again.status == STATUS_TIMED_OUT
    assert result_again.error == ERROR_DEADLINE_EXPIRED
    assert result_again.publication is None
    assert description.status == WorkflowExecutionStatus.COMPLETED
    assert late.late is True
    assert ledger.accepted == []
    assert publication["rows"] == 0
    assert publication["artifacts"] == 0
    assert _terminal_state_changes(log_records) == 0
    return _base_record(
        run_id=run_id,
        scenario="late_approval_after_timeout",
        job=job,
        task_queue=task_queue,
        status=result.status,
        terminal_reason=result.error,
        started_at_utc=_epoch_utc(started_at),
        completed_at_utc=_epoch_utc(completed_at),
        completion_duration_seconds=completed_monotonic - started_monotonic,
        workflow_identity=workflow_identity,
        ledger=ledger,
        log_records=log_records,
        records=records,
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=history_path,
        raw_workflow_logs=logs_path,
        terminal_state_changes=0,
        notes=(
            SIMULATED_NOTE
            + " The job timed out at its deadline; the late approval was"
            " rejected and the terminal state did not change."
        ),
    )



async def run_race_approval_cancel_completion(
    client: Client, run_id: str, scenario_dir: Path
) -> dict[str, Any]:
    """Scenario 5: approval, cancellation and step completion almost simultaneous."""
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    history_path = scenario_dir / "history.json"
    logs_path = scenario_dir / "workflow-logs.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-p2-race")
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120.0)
    plan = fault_harness.FaultPlan(
        rules=(
            fault_harness.FaultRule(
                activity="decide_next_action",
                action=fault_harness.FAULT_SLEEP,
                step_number=1,
                delay_seconds=5.0,
            ),
        )
    )
    harness = fault_harness.Harness(
        scripts=_approval_scripts(job.job_id),
        plan=plan,
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    ledger = fault_harness.EventLedger()
    probe = fault_harness.CancellationProbe(reason="race cancel")
    with _isolated_storage(storage_root), _capture_workflow_logs() as capture:
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow],
            activities=fault_harness.build_fake_activities(harness),
            identity="worker-1",
        ):
            started_at = time.time()
            started_monotonic = time.monotonic()
            handle = await client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            approval_id = state.approval_id
            approval_task = asyncio.create_task(
                fault_harness.submit_event(
                    handle,
                    _approval_event(
                        job.job_id, approval_id, event_id="race-1"
                    ),
                    ledger=ledger,
                )
            )
            cancel_task = asyncio.create_task(probe.request(handle))
            await asyncio.gather(approval_task, cancel_task)
            exc = await _await_cancelled(handle)
            probe.observe_closed()
            description = await handle.describe()
            try:
                await handle.cancel(reason="second cancel")
            except RPCError:
                pass
            late = await fault_harness.submit_event(
                handle,
                _approval_event(
                    job.job_id, approval_id, event_id="race-late"
                ),
                ledger=ledger,
            )
            description_after = await handle.describe()
            completed_at = time.time()
            completed_monotonic = time.monotonic()
            workflow_identity = await _workflow_identity(handle)
            history = await fault_harness.fetch_history_events(handle)
            records = list(harness.recorder.events)
    probe.observe_stop(records)
    log_records = list(capture.records)
    _write_history(history_path, history)
    _write_workflow_logs(logs_path, log_records)
    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
    assert exc is not None
    assert is_cancelled_exception(exc.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED
    assert description_after.status == WorkflowExecutionStatus.CANCELED
    assert late.late is True
    assert len(ledger.accepted) <= 1
    assert publication["rows"] == 0
    assert publication["artifacts"] == 0
    assert _terminal_state_changes(log_records) == 0
    transitions = [
        (r["payload"].get("from_status"), r["payload"].get("to_status"))
        for r in log_records
        if r["payload"].get("event") == "state_transition"
    ]
    assert transitions[-1][1] == STATUS_CANCELLED
    assert all(to_status != STATUS_SUCCEEDED for _, to_status in transitions)
    return _base_record(
        run_id=run_id,
        scenario="race_approval_cancel_completion",
        job=job,
        task_queue=task_queue,
        status=STATUS_CANCELLED,
        terminal_reason=ERROR_CANCELLED,
        started_at_utc=_epoch_utc(started_at),
        completed_at_utc=_epoch_utc(completed_at),
        completion_duration_seconds=completed_monotonic - started_monotonic,
        workflow_identity=workflow_identity,
        ledger=ledger,
        log_records=log_records,
        records=records,
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=history_path,
        raw_workflow_logs=logs_path,
        cancellation=_cancellation_metrics(probe, history),
        terminal_state_changes=0,
        notes=(
            SIMULATED_NOTE
            + " Approval and cancellation were delivered concurrently; the"
            " documented race rule resolved the outcome to CANCELLED."
        ),
    )



async def run_worker_restart_while_waiting(
    client: Client, address: str, run_id: str, scenario_dir: Path
) -> dict[str, Any]:
    """Scenario 6: a real Worker process is killed while waiting; state preserved."""
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    history_path = scenario_dir / "history.json"
    logs_path = scenario_dir / "workflow-logs.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-p2-restart")
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120.0)
    scripts = _approval_scripts(job.job_id)
    worker_1 = fault_harness.Harness(
        scripts=scripts,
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
    ready_1 = scenario_dir / "worker-1.ready.json"
    ready_2 = scenario_dir / "worker-2.ready.json"
    log_1 = scenario_dir / "worker-1.log"
    log_2 = scenario_dir / "worker-2.log"
    ledger = fault_harness.EventLedger()
    process_1 = _spawn_worker(
        address=address,
        task_queue=task_queue,
        storage_root=storage_root,
        config_path=config_1,
        label="worker-1",
        ready_file=ready_1,
        log_file=log_1,
    )
    process_2 = None
    try:
        await _wait_ready(ready_1, process_1, description="worker-1 ready")
        started_at = time.time()
        started_monotonic = time.monotonic()
        handle = await client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        waiting_state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
        assert waiting_state.approval_id == f"{job.job_id}:approval:0"
        assert waiting_state.deadline_at == job.deadline_at
        assert waiting_state.draft_uri is not None
        process_1.kill()
        await asyncio.to_thread(process_1.wait, 15)
        process_2 = _spawn_worker(
            address=address,
            task_queue=task_queue,
            storage_root=storage_root,
            config_path=config_2,
            label="worker-2",
            ready_file=ready_2,
            log_file=log_2,
        )
        await _wait_ready(ready_2, process_2, description="worker-2 ready")
        resumed_state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
        assert resumed_state.approval_id == waiting_state.approval_id
        assert resumed_state.draft_uri == waiting_state.draft_uri
        assert resumed_state.deadline_at == waiting_state.deadline_at
        record = await fault_harness.submit_event(
            handle,
            _approval_event(
                job.job_id, resumed_state.approval_id, event_id="approval-1"
            ),
            ledger=ledger,
        )
        assert record.accepted is True
        result = await asyncio.wait_for(handle.result(), timeout=60)
        completed_at = time.time()
        completed_monotonic = time.monotonic()
        workflow_identity = await _workflow_identity(handle)
        history = await fault_harness.fetch_history_events(handle)
    finally:
        await _kill(process_1)
        await _kill(process_2)
    log_records = _parse_workflow_log_file(log_2)
    _write_history(history_path, history)
    _write_workflow_logs(logs_path, log_records)
    records = fault_harness.read_events(event_log)
    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
    assert result.status == STATUS_SUCCEEDED
    assert result.steps_completed == 2
    assert result.publication is not None
    assert publication["rows"] == 1
    assert publication["rows_for_key"] == 1
    assert publication["artifacts"] == 1
    assert publication["duplicate_logical_publications"] == 0
    for activity in ("decide_next_action", "save_draft"):
        entries = fault_harness.filter_records(
            records, activity=activity, step_number=0
        )
        assert {(r.attempt, r.event, r.label) for r in entries} == {
            (1, "started", "worker-1"),
            (1, "completed", "worker-1"),
        }
    assert (
        fault_harness.filter_records(records, label="worker-2", step_number=0)
        == []
    )
    step_1 = fault_harness.filter_records(records, step_number=1)
    assert {record.label for record in step_1} == {"worker-2"}
    return _base_record(
        run_id=run_id,
        scenario="worker_restart_while_waiting",
        job=job,
        task_queue=task_queue,
        status=result.status,
        terminal_reason=result.error,
        started_at_utc=_epoch_utc(started_at),
        completed_at_utc=_epoch_utc(completed_at),
        completion_duration_seconds=completed_monotonic - started_monotonic,
        workflow_identity=workflow_identity,
        ledger=ledger,
        log_records=log_records,
        records=records,
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=history_path,
        raw_workflow_logs=logs_path,
        notes=(
            SIMULATED_NOTE
            + " Worker 1 was hard-killed while waiting; Worker 2 replayed the"
            " wait state and resumed after the normal approval event."
        ),
    )



async def run_cancel_while_queued(
    client: Client, run_id: str, scenario_dir: Path
) -> dict[str, Any]:
    """Cancellation while queued: no Activity is ever scheduled."""
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    history_path = scenario_dir / "history.json"
    logs_path = scenario_dir / "workflow-logs.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-p2-cancel-queued")
    job = fault_harness.make_job(deadline_seconds=120.0)
    harness = fault_harness.Harness(
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    ledger = fault_harness.EventLedger()
    probe = fault_harness.CancellationProbe(reason="cancel queued")
    with _isolated_storage(storage_root), _capture_workflow_logs() as capture:
        started_at = time.time()
        started_monotonic = time.monotonic()
        handle = await client.start_workflow(
            AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
        )
        await probe.request(handle)
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow],
            activities=fault_harness.build_fake_activities(harness),
            identity="worker-1",
        ):
            exc = await _await_cancelled(handle)
            probe.observe_closed()
            description = await handle.describe()
            completed_at = time.time()
            completed_monotonic = time.monotonic()
            workflow_identity = await _workflow_identity(handle)
            history = await fault_harness.fetch_history_events(handle)
            records = list(harness.recorder.events)
    probe.observe_stop(records)
    log_records = list(capture.records)
    _write_history(history_path, history)
    _write_workflow_logs(logs_path, log_records)
    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
    assert exc is not None
    assert is_cancelled_exception(exc.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED
    assert records == []
    assert probe.stop_seconds == 0.0
    assert probe.close_seconds is not None
    assert probe.close_seconds < 30.0
    assert publication["rows"] == 0
    assert _terminal_state_changes(log_records) == 0
    transitions = [
        (r["payload"].get("from_status"), r["payload"].get("to_status"))
        for r in log_records
        if r["payload"].get("event") == "state_transition"
    ]
    assert (STATUS_QUEUED, STATUS_CANCELLED) in transitions
    return _base_record(
        run_id=run_id,
        scenario="cancel_while_queued",
        job=job,
        task_queue=task_queue,
        status=STATUS_CANCELLED,
        terminal_reason=ERROR_CANCELLED,
        started_at_utc=_epoch_utc(started_at),
        completed_at_utc=_epoch_utc(completed_at),
        completion_duration_seconds=completed_monotonic - started_monotonic,
        workflow_identity=workflow_identity,
        ledger=ledger,
        log_records=log_records,
        records=records,
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=history_path,
        raw_workflow_logs=logs_path,
        cancellation=_cancellation_metrics(probe, history),
        terminal_state_changes=0,
        notes=(
            SIMULATED_NOTE
            + " The job was cancelled before any Worker started it; no"
            " Activity was scheduled."
        ),
    )



async def run_cancel_while_running(
    client: Client, run_id: str, scenario_dir: Path
) -> dict[str, Any]:
    """Cancellation while running: no new step is launched after the request."""
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    history_path = scenario_dir / "history.json"
    logs_path = scenario_dir / "workflow-logs.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-p2-cancel-running")
    job = fault_harness.make_job(deadline_seconds=120.0)
    plan = fault_harness.FaultPlan(
        rules=(
            fault_harness.FaultRule(
                activity="decide_next_action",
                action=fault_harness.FAULT_SLEEP,
                step_number=0,
                delay_seconds=30.0,
            ),
        )
    )
    harness = fault_harness.Harness(
        plan=plan,
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    ledger = fault_harness.EventLedger()
    probe = fault_harness.CancellationProbe(reason="cancel running")
    with _isolated_storage(storage_root), _capture_workflow_logs() as capture:
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow],
            activities=fault_harness.build_fake_activities(harness),
            identity="worker-1",
        ):
            started_at = time.time()
            started_monotonic = time.monotonic()
            handle = await client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            await _wait_for_activity(harness, "decide_next_action", 0)
            await probe.request(handle)
            exc = await _await_cancelled(handle)
            probe.observe_closed()
            description = await handle.describe()
            completed_at = time.time()
            completed_monotonic = time.monotonic()
            workflow_identity = await _workflow_identity(handle)
            history = await fault_harness.fetch_history_events(handle)
            records = list(harness.recorder.events)
    probe.observe_stop(records)
    log_records = list(capture.records)
    _write_history(history_path, history)
    _write_workflow_logs(logs_path, log_records)
    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
    assert exc is not None
    assert is_cancelled_exception(exc.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED
    assert fault_harness.records_after(records, probe.requested_at) == []
    assert probe.stop_seconds == 0.0
    assert probe.close_seconds is not None
    assert probe.close_seconds < 30.0
    assert publication["rows"] == 0
    assert _terminal_state_changes(log_records) == 0
    names = fault_harness.history_event_names(history)
    assert "WORKFLOW_EXECUTION_CANCEL_REQUESTED" in names
    assert "ACTIVITY_TASK_CANCEL_REQUESTED" in names
    assert "ACTIVITY_TASK_COMPLETED" not in names
    assert names[-1] == "WORKFLOW_EXECUTION_CANCELED"
    return _base_record(
        run_id=run_id,
        scenario="cancel_while_running",
        job=job,
        task_queue=task_queue,
        status=STATUS_CANCELLED,
        terminal_reason=ERROR_CANCELLED,
        started_at_utc=_epoch_utc(started_at),
        completed_at_utc=_epoch_utc(completed_at),
        completion_duration_seconds=completed_monotonic - started_monotonic,
        workflow_identity=workflow_identity,
        ledger=ledger,
        log_records=log_records,
        records=records,
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=history_path,
        raw_workflow_logs=logs_path,
        cancellation=_cancellation_metrics(probe, history),
        terminal_state_changes=0,
        notes=(
            SIMULATED_NOTE
            + " The job was cancelled during a slow step; the in-flight"
            " Activity was cancelled and no new step was launched."
        ),
    )



async def run_cancel_while_waiting(
    client: Client, run_id: str, scenario_dir: Path
) -> dict[str, Any]:
    """Cancellation while waiting: the durable wait is interrupted."""
    storage_root = scenario_dir / "storage"
    event_log = scenario_dir / "events.jsonl"
    history_path = scenario_dir / "history.json"
    logs_path = scenario_dir / "workflow-logs.jsonl"
    task_queue = fault_harness.unique_task_queue("exp-p2-cancel-waiting")
    job = fault_harness.make_job(require_approval=True, deadline_seconds=120.0)
    harness = fault_harness.Harness(
        scripts=_approval_scripts(job.job_id),
        recorder=fault_harness.EventRecorder(path=event_log),
        label="worker-1",
    )
    ledger = fault_harness.EventLedger()
    probe = fault_harness.CancellationProbe(reason="cancel waiting")
    with _isolated_storage(storage_root), _capture_workflow_logs() as capture:
        async with Worker(
            client,
            task_queue=task_queue,
            workflows=[AgentJobWorkflow],
            activities=fault_harness.build_fake_activities(harness),
            identity="worker-1",
        ):
            started_at = time.time()
            started_monotonic = time.monotonic()
            handle = await client.start_workflow(
                AgentJobWorkflow.run, job, id=job.job_id, task_queue=task_queue
            )
            state = await _wait_for_status(handle, STATUS_WAITING_EVENT)
            assert state.approval_id == f"{job.job_id}:approval:0"
            await probe.request(handle)
            exc = await _await_cancelled(handle)
            probe.observe_closed()
            description = await handle.describe()
            completed_at = time.time()
            completed_monotonic = time.monotonic()
            workflow_identity = await _workflow_identity(handle)
            history = await fault_harness.fetch_history_events(handle)
            records = list(harness.recorder.events)
    probe.observe_stop(records)
    log_records = list(capture.records)
    _write_history(history_path, history)
    _write_workflow_logs(logs_path, log_records)
    publication = _publication_for_key(
        storage_root, f"{job.job_id}:publish:final"
    )
    assert exc is not None
    assert is_cancelled_exception(exc.cause)
    assert description.status == WorkflowExecutionStatus.CANCELED
    assert probe.stop_seconds == 0.0
    assert probe.close_seconds is not None
    assert probe.close_seconds < 30.0
    assert fault_harness.records_after(records, probe.requested_at) == []
    assert publication["rows"] == 0
    assert _terminal_state_changes(log_records) == 0
    transitions = [
        (r["payload"].get("from_status"), r["payload"].get("to_status"))
        for r in log_records
        if r["payload"].get("event") == "state_transition"
    ]
    assert (STATUS_WAITING_EVENT, STATUS_CANCELLED) in transitions
    return _base_record(
        run_id=run_id,
        scenario="cancel_while_waiting",
        job=job,
        task_queue=task_queue,
        status=STATUS_CANCELLED,
        terminal_reason=ERROR_CANCELLED,
        started_at_utc=_epoch_utc(started_at),
        completed_at_utc=_epoch_utc(completed_at),
        completion_duration_seconds=completed_monotonic - started_monotonic,
        workflow_identity=workflow_identity,
        ledger=ledger,
        log_records=log_records,
        records=records,
        publication=publication,
        history=history,
        raw_event_log=event_log,
        raw_history=history_path,
        raw_workflow_logs=logs_path,
        cancellation=_cancellation_metrics(probe, history),
        terminal_state_changes=0,
        notes=(
            SIMULATED_NOTE
            + " The job was cancelled while waiting for approval; the durable"
            " wait was interrupted and no publication was created."
        ),
    )



def _aggregate(scenario: str, runs: list[dict[str, Any]]) -> dict[str, Any]:
    latencies = [
        obs["latency_seconds"]
        for run in runs
        for obs in run["event_latency_observations"]
    ]
    client_latencies = [
        obs["client_latency_seconds"]
        for run in runs
        for obs in run["event_latency_observations"]
        if obs.get("client_latency_seconds") is not None
    ]
    stop_seconds = [
        run["cancellation"]["stop_seconds"]
        for run in runs
        if run.get("cancellation")
        and run["cancellation"].get("stop_seconds") is not None
    ]
    close_seconds = [
        run["cancellation"]["close_seconds"]
        for run in runs
        if run.get("cancellation")
        and run["cancellation"].get("close_seconds") is not None
    ]
    durations = [run["completion_duration_monotonic_seconds"] for run in runs]
    statuses: dict[str, int] = {}
    reasons: dict[str, int] = {}
    rejected: dict[str, int] = {}
    attempts: dict[str, int] = {}
    publication = {
        "rows": 0,
        "rows_for_key": 0,
        "artifacts": 0,
        "duplicate_logical_publications": 0,
    }
    for run in runs:
        statuses[run["status"]] = statuses.get(run["status"], 0) + 1
        reason = run["terminal_reason"] or "none"
        reasons[reason] = reasons.get(reason, 0) + 1
        for key, value in run["event_counts"]["rejected_by_reason"].items():
            rejected[key] = rejected.get(key, 0) + value
        for key, value in run["activity_attempts"].items():
            attempts[key] = attempts.get(key, 0) + value
        for key in publication:
            publication[key] += run["publication"].get(key, 0)
    return {
        "scenario": scenario,
        "repetitions": len(runs),
        "run_ids": [run["run_id"] for run in runs],
        "job_ids": [run["job_id"] for run in runs],
        "workflow_run_ids": [run["workflow_run_id"] for run in runs],
        "statuses": statuses,
        "terminal_reasons": reasons,
        "completion_duration_monotonic_seconds": _stats(durations),
        "event_latency_seconds": {
            **_stats(latencies),
            "measurement_points": LATENCY_MEASUREMENT_POINTS,
            "observations": [
                obs
                for run in runs
                for obs in run["event_latency_observations"]
            ],
        },
        "client_event_latency_seconds": {
            **_stats(client_latencies),
            "measurement_points": CLIENT_LATENCY_MEASUREMENT_POINTS,
        },
        "duplicate_events": sum(run["duplicate_events"] for run in runs),
        "late_events": sum(run["late_events"] for run in runs),
        "invalid_state_transitions": sum(
            run["invalid_state_transitions"] for run in runs
        ),
        "terminal_state_changes": sum(
            run["terminal_state_changes"] for run in runs
        ),
        "rejected_events_by_reason": dict(sorted(rejected.items())),
        "cancellation_stop_seconds": {
            **_stats(stop_seconds),
            "measurement_points": CANCELLATION_MEASUREMENT_POINTS,
        },
        "cancellation_close_seconds": _stats(close_seconds),
        "activity_attempts": dict(sorted(attempts.items())),
        "publication": publication,
        "token_usage": {"status": "not applicable (simulated)"},
        "monetary_cost": {"status": "not reported (pricing unknown)"},
        "runs": runs,
    }


async def _run_repetitions(
    *,
    scenario: str,
    repetitions: int,
    experiment_run_id: str,
    work_dir: Path,
    runner: Callable[[str, Path], Awaitable[dict[str, Any]]],
) -> dict[str, Any]:
    runs: list[dict[str, Any]] = []
    for index in range(1, repetitions + 1):
        run_id = f"{experiment_run_id}-{scenario}-r{index}"
        scenario_dir = work_dir / scenario / f"r{index}"
        scenario_dir.mkdir(parents=True, exist_ok=True)
        runs.append(await runner(run_id, scenario_dir))
    return _aggregate(scenario, runs)



async def run_experiment(
    address: str,
    work_dir: Path,
    *,
    experiment_run_id: str,
    repetitions: int,
) -> dict[str, Any]:
    """Run every Part 2 scenario with deterministic simulated Activities."""
    client = await Client.connect(address)
    scenarios: list[dict[str, Any]] = []

    async def _in_process(
        runner: Callable[[Client, str, Path], Awaitable[dict[str, Any]]],
    ) -> Callable[[str, Path], Awaitable[dict[str, Any]]]:
        async def wrapped(run_id: str, scenario_dir: Path) -> dict[str, Any]:
            return await runner(client, run_id, scenario_dir)

        return wrapped

    async def _restart(run_id: str, scenario_dir: Path) -> dict[str, Any]:
        return await run_worker_restart_while_waiting(
            client, address, run_id, scenario_dir
        )

    plan: list[tuple[str, Callable[[str, Path], Awaitable[dict[str, Any]]]]] = [
        ("approval_on_time", await _in_process(run_approval_on_time)),
        (
            "approval_missing_timeout",
            await _in_process(run_approval_missing_timeout),
        ),
        ("duplicate_event", await _in_process(run_duplicate_event)),
        (
            "invalid_transition_events",
            await _in_process(run_invalid_transition_events),
        ),
        (
            "late_approval_after_cancel",
            await _in_process(run_late_approval_after_cancel),
        ),
        (
            "late_approval_after_timeout",
            await _in_process(run_late_approval_after_timeout),
        ),
        (
            "race_approval_cancel_completion",
            await _in_process(run_race_approval_cancel_completion),
        ),
        ("worker_restart_while_waiting", _restart),
        ("cancel_while_queued", await _in_process(run_cancel_while_queued)),
        ("cancel_while_running", await _in_process(run_cancel_while_running)),
        ("cancel_while_waiting", await _in_process(run_cancel_while_waiting)),
    ]
    for scenario, runner in plan:
        scenarios.append(
            await _run_repetitions(
                scenario=scenario,
                repetitions=repetitions,
                experiment_run_id=experiment_run_id,
                work_dir=work_dir,
                runner=runner,
            )
        )
    return {
        "experiment_run_id": experiment_run_id,
        "generated_at_utc": _utc_now(),
        "address": address,
        "work_dir": str(work_dir),
        "repetitions": repetitions,
        "simulated": True,
        "note": SIMULATED_NOTE,
        "configuration": _configuration(),
        "scenarios": scenarios,
    }



CSV_COLUMNS = [
    "scenario",
    "repetitions",
    "statuses",
    "terminal_reasons",
    "completion_duration_p50_seconds",
    "completion_duration_p95_seconds",
    "event_latency_p50_seconds",
    "event_latency_p95_seconds",
    "event_latency_observations",
    "client_event_latency_p50_seconds",
    "client_event_latency_p95_seconds",
    "client_event_latency_observations",
    "duplicate_events",
    "late_events",
    "invalid_state_transitions",
    "terminal_state_changes",
    "cancellation_stop_p50_seconds",
    "cancellation_stop_p95_seconds",
    "cancellation_stop_observations",
    "cancellation_close_p50_seconds",
    "cancellation_close_p95_seconds",
    "publication_rows",
    "duplicate_logical_publications",
    "token_usage_status",
    "monetary_cost_status",
    "run_ids",
]


def _csv_row(scenario: dict[str, Any]) -> dict[str, Any]:
    latency = scenario["event_latency_seconds"]
    client_latency = scenario["client_event_latency_seconds"]
    stop = scenario["cancellation_stop_seconds"]
    close = scenario["cancellation_close_seconds"]
    duration = scenario["completion_duration_monotonic_seconds"]
    publication = scenario["publication"]
    return {
        "scenario": scenario["scenario"],
        "repetitions": scenario["repetitions"],
        "statuses": json.dumps(scenario["statuses"], sort_keys=True),
        "terminal_reasons": json.dumps(
            scenario["terminal_reasons"], sort_keys=True
        ),
        "completion_duration_p50_seconds": duration["p50"],
        "completion_duration_p95_seconds": duration["p95"],
        "event_latency_p50_seconds": latency["p50"],
        "event_latency_p95_seconds": latency["p95"],
        "event_latency_observations": latency["n"],
        "client_event_latency_p50_seconds": client_latency["p50"],
        "client_event_latency_p95_seconds": client_latency["p95"],
        "client_event_latency_observations": client_latency["n"],
        "duplicate_events": scenario["duplicate_events"],
        "late_events": scenario["late_events"],
        "invalid_state_transitions": scenario["invalid_state_transitions"],
        "terminal_state_changes": scenario["terminal_state_changes"],
        "cancellation_stop_p50_seconds": stop["p50"],
        "cancellation_stop_p95_seconds": stop["p95"],
        "cancellation_stop_observations": stop["n"],
        "cancellation_close_p50_seconds": close["p50"],
        "cancellation_close_p95_seconds": close["p95"],
        "publication_rows": publication["rows"],
        "duplicate_logical_publications": publication[
            "duplicate_logical_publications"
        ],
        "token_usage_status": scenario["token_usage"]["status"],
        "monetary_cost_status": scenario["monetary_cost"]["status"],
        "run_ids": json.dumps(scenario["run_ids"]),
    }


def _write_csv(path: Path, scenarios: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        for scenario in scenarios:
            writer.writerow(_csv_row(scenario))


def _write_outputs(output_dir: Path, summary: dict[str, Any]) -> dict[str, str]:
    output_dir.mkdir(parents=True, exist_ok=True)
    raw_root = output_dir / "raw"
    for scenario in summary["scenarios"]:
        for run in scenario["runs"]:
            run_id = run["run_id"]
            target_dir = raw_root / run_id
            target_dir.mkdir(parents=True, exist_ok=True)
            for name, key in (
                ("events.jsonl", "raw_event_log"),
                ("history.json", "raw_history"),
                ("workflow-logs.jsonl", "raw_workflow_logs"),
            ):
                source = Path(run[key])
                if source.is_file():
                    shutil.copy2(source, target_dir / name)
                run[key] = str(target_dir / name)
    json_path = output_dir / "part2-runs.json"
    csv_path = output_dir / "part2-runs.csv"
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
            "Directory for raw JSON/CSV measurements and per-run event/history/"
            "Workflow-log files (default: docs/measurements)."
        ),
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help=(
            "Experiment run id recorded in every scenario (default: "
            "part2-<UTC timestamp>-<short uuid>)."
        ),
    )
    parser.add_argument(
        "--repetitions",
        type=int,
        default=5,
        help=(
            "Repetitions per scenario (default: 5). Each repetition uses a "
            "fresh job, task queue and isolated storage."
        ),
    )
    args = parser.parse_args(argv)
    if args.repetitions < 1:
        parser.error("--repetitions must be >= 1")
    work_dir = (
        Path(args.work_dir)
        if args.work_dir
        else Path(tempfile.mkdtemp(prefix="temporal-part2-"))
    )
    experiment_run_id = args.run_id or (
        f"part2-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-"
        f"{uuid.uuid4().hex[:6]}"
    )
    summary = asyncio.run(
        run_experiment(
            args.address,
            work_dir,
            experiment_run_id=experiment_run_id,
            repetitions=args.repetitions,
        )
    )
    _write_outputs(Path(args.output_dir), summary)
    print(json.dumps(summary, indent=2, sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

