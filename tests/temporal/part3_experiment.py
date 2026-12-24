"""Part 3 load experiment runner against the running Temporal Server.

Runs the Part 3 load experiment with deterministic simulated Activities (no
real LLM, API key or OpenViking corpus) and records the Part 3 metrics:

* four tenants (one heavy + three light) and two experiment-only job classes
  (``short`` ~1s steps, ``long`` ~10s steps);
* three phases: steady load below capacity, a burst above capacity and
  recovery after the burst;
* two scheduler policies (``fair`` round-robin and ``fifo`` comparison) with
  the same limits, task queue, Worker resources and incoming job stream for a
  given seed;
* at least three runs per policy with recorded seeds.

The experiment connects to the already-running Temporal Server (``--address``
/ ``TEMPORAL_ADDRESS``, default ``localhost:7233``); it does not start another
Temporal deployment. Each run uses one Activity Worker process
(``tests/temporal/worker_process.py --role activity``) with
``max_concurrent_activities >= total_limit`` (the scheduler is the concurrency
limit; the Worker setting is a safety net) and an in-process Workflow Worker
for ``AgentJobWorkflow`` and ``SchedulerWorkflow``. Storage is isolated under a
temporary directory per run; the repository's ``reports/`` and ``data/`` are
never used as scratch space.

Measurement points
------------------
* Waiting time: ``wait_seconds = granted_at - enqueued_at`` from the scheduler
  Workflow's ``workflow.now()`` (enqueue = the scheduler accepts the permit
  request in ``_enqueue_request``; grant = ``_grant_request`` emits
  ``slot_granted`` with ``wait_seconds``). This is enqueue -> permit grant.
* Step-start latency (secondary): the first ``decide_next_action`` Activity
  ``started`` timestamp (Activity event log, wall clock) minus the scheduler
  ``permit_requested`` log timestamp (wall clock, same machine). It includes
  queue wait + grant signal + Workflow scheduling + Activity dispatch.
* Active steps: ``active_total``/``active_steps`` = granted/active permits
  (the scheduler's capacity tokens), not physically executing Activities.
  ``executing_activities`` is measured separately from the Activity event log
  (overlapping ``started`` to ``completed``/``failed``/``cancelled``
  intervals).
* Completion duration: ``completed_at_monotonic - submitted_at_monotonic``
  (client monotonic clock); also ``workflow_duration_seconds`` from the
  ``job_started``/``job_finished`` Workflow log timestamps (UTC).
* Throughput: ``succeeded_jobs / (last_completion - first_submission)`` and
  ``terminal_jobs / (last_completion - first_submission)``.

All measurements are deterministic and simulated: wall-clock timings are real,
but no real LLM/API call or token consumption is measured. Token usage is
``not applicable (simulated)`` and monetary cost is ``not reported (pricing
unknown)``. Temporal native Fairness is not used: the scheduler's ``fair`` and
``fifo`` policies are the scheduling mechanism, so no
``matching.enableFairness=true`` server flag is required.

Raw measurements are written as JSON/CSV under ``--output-dir`` (default
``docs/measurements``) with per-run raw files under ``raw/<run_id>/``.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import csv
import dataclasses
import importlib.metadata
import json
import logging
import math
import os
import platform
import random
import shutil
import sys
import tempfile
import threading
import time
import uuid
from collections import Counter, defaultdict
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import fault_harness
from temporalio.api.enums.v1 import EventType
from temporalio.client import Client
from temporalio.worker import Worker

from openviking_agent.temporal.job_creation import create_job, job_id_for
from openviking_agent.temporal.models import (
    ERROR_ADMISSION_REJECTED,
    ERROR_DEADLINE_EXPIRED,
    POLICY_FAIR,
    POLICY_FIFO,
    SCHEDULER_POLICIES,
    STATUS_CANCELLED,
    STATUS_FAILED,
    STATUS_SUCCEEDED,
    STATUS_TIMED_OUT,
    TERMINAL_STATUSES,
    JobInput,
    SchedulerConfig,
    SchedulerStateView,
    scheduler_workflow_id,
)
from openviking_agent.temporal.scheduler import SchedulerWorkflow
from openviking_agent.temporal.workflows import AgentJobWorkflow

DEFAULT_SEED_BASE = 20261222
DEFAULT_TENANTS = ("tenant-heavy", "tenant-a", "tenant-b", "tenant-c")
DEFAULT_HEAVY_TENANT = "tenant-heavy"
DEFAULT_HEAVY_SHARE = 0.4
JOB_CLASSES = ("short", "long")
STEPS_PER_JOB = 2
SIMULATED_TOKEN_USAGE = "not applicable (simulated)"
MONETARY_COST = "not reported (pricing unknown)"
TEMPORAL_FAIRNESS_NOTE = (
    "not used: the scheduler's fair/fifo policies are the scheduling "
    "mechanism; no matching.enableFairness=true server flag is required and "
    "no negative control is applicable"
)


@dataclass(frozen=True)
class PhaseSpec:
    """One arrival phase of the seeded job stream."""

    name: str
    start: float
    end: float
    jobs: int

    @property
    def rate(self) -> float:
        return self.jobs / (self.end - self.start)


DEFAULT_PHASES = (
    PhaseSpec(name="steady", start=0.0, end=24.0, jobs=12),
    PhaseSpec(name="burst", start=24.0, end=39.0, jobs=60),
    PhaseSpec(name="recovery", start=39.0, end=59.0, jobs=8),
)


@dataclass(frozen=True)
class JobSpec:
    """One logical job in the seeded stream (same for fair and FIFO)."""

    index: int
    phase: str
    arrival_offset: float
    tenant_id: str
    job_class: str
    idempotency_key: str
    job_id: str
    question: str


@dataclass(frozen=True)
class SubmittedJob:
    """One submitted job with its client-side submission timestamps."""

    spec: JobSpec
    handle: Any
    submitted_mono: float
    submitted_epoch: float
    submitted_utc: str
    duplicate: bool


@dataclass(frozen=True)
class ExperimentSettings:
    """Resolved experiment settings for one invocation."""

    address: str
    output_dir: Path
    work_dir: Path
    run_id: str
    seeds: tuple[int, ...]
    policies: tuple[str, ...]
    total_limit: int
    per_user_limit: int
    queue_limit: int
    tick_seconds: float
    short_step_seconds: float
    long_step_seconds: float
    deadline_seconds: float
    sample_interval: float
    max_concurrent_activities: int
    max_concurrent_workflow_tasks: int
    run_timeout: float
    tenants: tuple[str, ...]
    heavy_tenant: str
    heavy_share: float
    phases: tuple[PhaseSpec, ...]
    keep_work_dir: bool


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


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
        return {
            "n": 0,
            "p50": None,
            "p95": None,
            "min": None,
            "max": None,
            "mean": None,
        }
    return {
        "n": len(values),
        "p50": _percentile(values, 50),
        "p95": _percentile(values, 95),
        "min": round(min(values), 6),
        "max": round(max(values), 6),
        "mean": round(sum(values) / len(values), 6),
    }


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n",
        encoding="utf-8",
    )


def _write_jsonl(path: Path, records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [json.dumps(record, sort_keys=True, default=str) for record in records]
    path.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")


def _write_csv(path: Path, rows: list[dict[str, Any]], fieldnames: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


async def _kill(process: Any) -> None:
    if process is not None and process.poll() is None:
        process.kill()
        await asyncio.to_thread(process.wait, 15)


async def _wait_ready(ready_file: Path, process: Any, *, description: str) -> None:
    def ready() -> bool:
        if process.poll() is not None:
            raise RuntimeError(
                f"{description}: worker process exited with {process.returncode}"
            )
        return ready_file.is_file()

    await fault_harness.wait_until(ready, timeout=60, description=description)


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




# ---------------------------------------------------------------------------
# Seeded job stream, decision scripts and harness config
# ---------------------------------------------------------------------------


def generate_stream(
    seed: int,
    *,
    run_id: str,
    phases: tuple[PhaseSpec, ...],
    tenants: tuple[str, ...],
    heavy_tenant: str,
    heavy_share: float,
) -> list[JobSpec]:
    """Generate the deterministic job stream for one seed.

    The logical stream (tenant, class, arrival offset, question) depends only
    on the seed and the phase/tenant configuration, so the fair and FIFO runs
    of a given seed receive the same incoming job stream. The idempotency key
    includes ``run_id`` so the deterministic Workflow IDs are unique per run
    (a closed Workflow ID cannot be reused with REJECT_DUPLICATE).
    """
    rng = random.Random(seed)
    light_tenants = [tenant for tenant in tenants if tenant != heavy_tenant]
    specs: list[JobSpec] = []
    index = 0
    for phase in phases:
        heavy_count = round(phase.jobs * heavy_share)
        light_total = phase.jobs - heavy_count
        base, remainder = divmod(light_total, len(light_tenants))
        counts = {heavy_tenant: heavy_count}
        for position, tenant in enumerate(light_tenants):
            counts[tenant] = base + (1 if position < remainder else 0)
        pairs: list[tuple[str, str]] = []
        for tenant in tenants:
            count = counts[tenant]
            short_count = count // 2
            long_count = count - short_count
            if count % 2 == 1 and rng.random() < 0.5:
                short_count, long_count = long_count, short_count
            pairs.extend([(tenant, JOB_CLASSES[0])] * short_count)
            pairs.extend([(tenant, JOB_CLASSES[1])] * long_count)
        rng.shuffle(pairs)
        for position, (tenant, job_class) in enumerate(pairs):
            offset = phase.start + (
                (position + rng.random()) * (phase.end - phase.start) / phase.jobs
            )
            key = f"{run_id}:{seed}:{index:04d}"
            specs.append(
                JobSpec(
                    index=index,
                    phase=phase.name,
                    arrival_offset=round(offset, 6),
                    tenant_id=tenant,
                    job_class=job_class,
                    idempotency_key=key,
                    job_id=job_id_for(tenant, key),
                    question=f"Part 3 load experiment job {index} ({job_class})",
                )
            )
            index += 1
    specs.sort(key=lambda spec: (spec.arrival_offset, spec.index))
    return specs


def build_scripts(specs: list[JobSpec]) -> list[fault_harness.DecisionScript]:
    """Two-step deterministic scripts: CALL_TOOL then COMPLETE."""
    scripts: list[fault_harness.DecisionScript] = []
    for spec in specs:
        scripts.append(
            fault_harness.DecisionScript(
                job_id=spec.job_id,
                step_number=0,
                action=fault_harness.SCRIPT_TOOL,
                tool_name="search",
                arguments={"query": f"q-{spec.index}"},
            )
        )
        scripts.append(
            fault_harness.DecisionScript(
                job_id=spec.job_id,
                step_number=1,
                action=fault_harness.SCRIPT_COMPLETE,
                report=f"deterministic report for {spec.job_id}",
            )
        )
    return scripts


def build_harness(
    specs: list[JobSpec],
    *,
    event_log: Path,
    label: str,
    short_step_seconds: float,
    long_step_seconds: float,
) -> fault_harness.Harness:
    return fault_harness.Harness(
        scripts=fault_harness.DecisionScripts(build_scripts(specs)),
        recorder=fault_harness.EventRecorder(event_log),
        label=label,
        job_classes={spec.job_id: spec.job_class for spec in specs},
        job_class_delays={
            JOB_CLASSES[0]: short_step_seconds,
            JOB_CLASSES[1]: long_step_seconds,
        },
    )


def build_job(
    spec: JobSpec,
    *,
    scheduler_id: str,
    deadline_seconds: float,
) -> JobInput:
    now = datetime.now(UTC)
    return JobInput(
        job_id=spec.job_id,
        tenant_id=spec.tenant_id,
        created_at=now,
        deadline_at=now + timedelta(seconds=deadline_seconds),
        priority=0,
        idempotency_key=spec.idempotency_key,
        document_ids=[],
        question=spec.question,
        require_approval=False,
        max_steps=16,
        scheduler_id=scheduler_id,
    )


def manifest_records(specs: list[JobSpec]) -> list[dict[str, Any]]:
    return [
        {
            "index": spec.index,
            "phase": spec.phase,
            "arrival_offset": spec.arrival_offset,
            "tenant_id": spec.tenant_id,
            "job_class": spec.job_class,
            "idempotency_key": spec.idempotency_key,
            "job_id": spec.job_id,
            "question": spec.question,
        }
        for spec in specs
    ]



# ---------------------------------------------------------------------------
# Run analysis helpers
# ---------------------------------------------------------------------------


async def _await_result(
    item: SubmittedJob,
) -> tuple[SubmittedJob, Any, BaseException | None]:
    try:
        result = await item.handle.result()
        return item, result, None
    except Exception as exc:  # noqa: BLE001 - recorded per job
        return item, None, exc


async def _scheduler_history(client: Client, scheduler_id: str) -> dict[str, Any]:
    handle = client.get_workflow_handle(scheduler_id)
    description = await handle.describe()
    history = await handle.fetch_history()
    counts = Counter(
        EventType.Name(event.event_type) for event in history.events
    )
    return {
        "workflow_id": scheduler_id,
        "run_id": description.run_id,
        "history_length": len(history.events),
        "event_counts": dict(sorted(counts.items())),
        "continued_as_new": counts.get(
            "EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW", 0
        ),
    }


def _count_files(path: Path) -> int:
    if not path.is_dir():
        return 0
    return sum(1 for item in path.iterdir() if item.is_file())


def _phase_for_time(t_rel: float, phases: tuple[PhaseSpec, ...]) -> str:
    if t_rel < phases[0].start:
        return "pre"
    for phase in phases:
        if phase.start <= t_rel < phase.end:
            return phase.name
    return "drain"


def _executing_at(
    timestamp: float,
    intervals: list[tuple[float, float, str, str, str | None, int | None]],
) -> int:
    return sum(
        1 for start, end, _, _, _, _ in intervals if start <= timestamp < end
    )


def _job_logs_by_job(
    workflow_logs: list[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for record in workflow_logs:
        payload = record.get("payload") or {}
        if payload.get("component") != "workflow":
            continue
        if payload.get("workflow_type") != "AgentJobWorkflow":
            continue
        job_id = payload.get("job_id")
        if job_id:
            grouped[str(job_id)].append(record)
    return grouped


def _first_log(
    records: list[dict[str, Any]], event: str
) -> dict[str, Any] | None:
    for record in records:
        if (record.get("payload") or {}).get("event") == event:
            return record
    return None


def _activity_started_by_step(
    activity_records: list[fault_harness.ActivityRecord],
) -> dict[tuple[str, int], float]:
    started: dict[tuple[str, int], float] = {}
    for record in activity_records:
        if record.event != "started":
            continue
        if record.activity != "decide_next_action":
            continue
        if record.job_id is None or record.step_number is None:
            continue
        key = (record.job_id, record.step_number)
        if key not in started or record.timestamp < started[key]:
            started[key] = record.timestamp
    return started


def _activity_attempts_by_job(
    activity_records: list[fault_harness.ActivityRecord],
) -> dict[str, Counter[str]]:
    attempts: dict[str, Counter[str]] = defaultdict(Counter)
    for record in activity_records:
        if record.event != "started" or record.job_id is None:
            continue
        attempts[record.job_id][record.activity] += 1
    return attempts


def _publication_commits_by_job(
    activity_records: list[fault_harness.ActivityRecord],
) -> dict[str, list[fault_harness.ActivityRecord]]:
    commits: dict[str, list[fault_harness.ActivityRecord]] = defaultdict(list)
    for record in activity_records:
        if record.event != "committed" or record.job_id is None:
            continue
        commits[record.job_id].append(record)
    return commits



def _permit_observations(
    slot_events: list[fault_harness.SlotEvent],
    specs_by_job: dict[str, JobSpec],
) -> list[dict[str, Any]]:
    """Waiting-time observations: enqueue -> permit grant (scheduler time)."""
    observations: list[dict[str, Any]] = []
    for event in slot_events:
        if event.event != "slot_granted":
            continue
        if event.job_id is None or event.wait_seconds is None:
            continue
        spec = specs_by_job.get(event.job_id)
        if spec is None:
            continue
        observations.append(
            {
                "job_id": event.job_id,
                "tenant_id": spec.tenant_id,
                "job_class": spec.job_class,
                "phase": spec.phase,
                "step_number": event.step_number,
                "permit_id": event.permit_id,
                "wait_seconds": float(event.wait_seconds),
            }
        )
    return observations


def _step_start_observations(
    slot_events: list[fault_harness.SlotEvent],
    specs_by_job: dict[str, JobSpec],
    activity_records: list[fault_harness.ActivityRecord],
) -> list[dict[str, Any]]:
    """Secondary latency: scheduler enqueue -> first Activity start (wall)."""
    started = _activity_started_by_step(activity_records)
    observations: list[dict[str, Any]] = []
    for event in slot_events:
        if event.event != "permit_requested":
            continue
        if event.job_id is None or event.step_number is None:
            continue
        spec = specs_by_job.get(event.job_id)
        if spec is None:
            continue
        started_at = started.get((event.job_id, event.step_number))
        if started_at is None:
            continue
        observations.append(
            {
                "job_id": event.job_id,
                "tenant_id": spec.tenant_id,
                "job_class": spec.job_class,
                "phase": spec.phase,
                "step_number": event.step_number,
                "permit_id": event.permit_id,
                "step_start_latency_seconds": round(
                    max(0.0, started_at - event.timestamp), 6
                ),
            }
        )
    return observations


def _group_stats(
    observations: list[dict[str, Any]],
    value_key: str,
) -> dict[str, dict[str, dict[str, Any]]]:
    """Group observations by tenant -> class -> scope and compute stats."""
    buckets: dict[tuple[str, str, str], list[float]] = defaultdict(list)
    for item in observations:
        tenant = str(item["tenant_id"])
        job_class = str(item["job_class"])
        step = int(item["step_number"])
        value = float(item[value_key])
        buckets[(tenant, job_class, "permit")].append(value)
        buckets[(tenant, job_class, f"step_{step}")].append(value)
        if step == 0:
            buckets[(tenant, job_class, "first_step")].append(value)
    result: dict[str, dict[str, dict[str, Any]]] = {}
    for (tenant, job_class, scope), values in buckets.items():
        result.setdefault(tenant, {}).setdefault(job_class, {})[scope] = _stats(
            values
        )
    return result


def _group_stats_by(
    observations: list[dict[str, Any]],
    value_key: str,
    group_key: str,
) -> dict[str, dict[str, Any]]:
    buckets: dict[str, list[float]] = defaultdict(list)
    for item in observations:
        buckets[str(item[group_key])].append(float(item[value_key]))
    return {key: _stats(values) for key, values in buckets.items()}



def _job_records(
    submitted: list[SubmittedJob],
    results: list[tuple[SubmittedJob, Any, BaseException | None]],
    workflow_logs: list[dict[str, Any]],
    activity_records: list[fault_harness.ActivityRecord],
    slot_events: list[fault_harness.SlotEvent],
    intervals: list[tuple[float, float, str, str, str | None, int | None]],
) -> list[dict[str, Any]]:
    result_by_job = {
        item.spec.job_id: (result, error) for item, result, error in results
    }
    logs_by_job = _job_logs_by_job(workflow_logs)
    attempts_by_job = _activity_attempts_by_job(activity_records)
    commits_by_job = _publication_commits_by_job(activity_records)
    started_by_step = _activity_started_by_step(activity_records)
    requested_by_permit = {
        event.permit_id: event
        for event in slot_events
        if event.event == "permit_requested" and event.permit_id is not None
    }
    granted_by_permit = {
        event.permit_id: event
        for event in slot_events
        if event.event == "slot_granted" and event.permit_id is not None
    }
    closed_by_permit = {
        event.permit_id: event
        for event in slot_events
        if event.event == "permit_closed" and event.permit_id is not None
    }
    rejected_by_job: dict[str, fault_harness.SlotEvent] = {}
    for event in slot_events:
        if event.event == "permit_rejected" and event.job_id is not None:
            rejected_by_job.setdefault(event.job_id, event)
    activity_seconds_by_job: dict[str, float] = defaultdict(float)
    for start, end, job_id, _, _, _ in intervals:
        if end == float("inf"):
            continue
        activity_seconds_by_job[job_id] += max(0.0, end - start)
    records: list[dict[str, Any]] = []
    for item in submitted:
        spec = item.spec
        job_id = spec.job_id
        result, error = result_by_job.get(job_id, (None, None))
        status = getattr(result, "status", None)
        job_error = getattr(result, "error", None)
        steps_completed = getattr(result, "steps_completed", None)
        logs = logs_by_job.get(job_id, [])
        started_log = _first_log(logs, "job_started")
        finished_log = _first_log(logs, "job_finished")
        workflow_duration = None
        if started_log and finished_log:
            workflow_duration = round(
                max(0.0, finished_log["created"] - started_log["created"]), 6
            )
        completed_epoch = finished_log["created"] if finished_log else None
        completion_duration = None
        if completed_epoch is not None:
            completion_duration = round(
                max(0.0, completed_epoch - item.submitted_epoch), 6
            )
        attempts = dict(attempts_by_job.get(job_id, {}))
        commits = commits_by_job.get(job_id, [])
        wait_step0 = None
        wait_step1 = None
        permit_held = 0.0
        step_start_0 = None
        step_start_1 = None
        for step in range(STEPS_PER_JOB):
            permit = f"{job_id}:{step}"
            granted = granted_by_permit.get(permit)
            if granted is not None and granted.wait_seconds is not None:
                if step == 0:
                    wait_step0 = float(granted.wait_seconds)
                else:
                    wait_step1 = float(granted.wait_seconds)
            closed = closed_by_permit.get(permit)
            if closed is not None:
                held = closed.raw.get("permit_held_seconds")
                if held is not None:
                    permit_held += float(held)
            requested = requested_by_permit.get(permit)
            started_at = started_by_step.get((job_id, step))
            if requested is not None and started_at is not None:
                latency = round(max(0.0, started_at - requested.timestamp), 6)
                if step == 0:
                    step_start_0 = latency
                else:
                    step_start_1 = latency
        rejected_event = rejected_by_job.get(job_id)
        rejected = bool(
            status == STATUS_FAILED
            and isinstance(job_error, str)
            and job_error.startswith(ERROR_ADMISSION_REJECTED)
        )
        deadline_expired = bool(
            status == STATUS_TIMED_OUT and job_error == ERROR_DEADLINE_EXPIRED
        )
        records.append(
            {
                "job_id": job_id,
                "index": spec.index,
                "phase": spec.phase,
                "tenant_id": spec.tenant_id,
                "job_class": spec.job_class,
                "arrival_offset": spec.arrival_offset,
                "submitted_at_utc": item.submitted_utc,
                "submitted_mono": item.submitted_mono,
                "submitted_epoch": item.submitted_epoch,
                "job_started_at_utc": (
                    started_log["created_at_utc"] if started_log else None
                ),
                "job_finished_at_utc": (
                    finished_log["created_at_utc"] if finished_log else None
                ),
                "completed_at_utc": (
                    finished_log["created_at_utc"] if finished_log else None
                ),
                "completed_epoch": completed_epoch,
                "completion_duration_seconds": completion_duration,
                "workflow_duration_seconds": workflow_duration,
                "status": status,
                "error": job_error,
                "steps_completed": steps_completed,
                "admission_state": getattr(result, "admission_state", None),
                "permit_id": getattr(result, "permit_id", None),
                "queue_position": getattr(result, "queue_position", None),
                "result_error": str(error) if error is not None else None,
                "attempts": attempts,
                "total_attempts": sum(attempts.values()),
                "publication_count": len(commits),
                "duplicate_publication_count": sum(
                    1 for record in commits if record.data.get("duplicate") is True
                ),
                "wait_seconds_step0": wait_step0,
                "wait_seconds_step1": wait_step1,
                "permit_held_seconds": round(permit_held, 6),
                "activity_execution_seconds": round(
                    activity_seconds_by_job.get(job_id, 0.0), 6
                ),
                "step_start_latency_step0": step_start_0,
                "step_start_latency_step1": step_start_1,
                "rejected": rejected,
                "rejected_step": (
                    rejected_event.step_number if rejected_event else None
                ),
                "deadline_expired": deadline_expired,
                "deadline_expired_while_queued": bool(
                    deadline_expired and steps_completed == 0
                ),
            }
        )
    return records



def _share_by_user(
    specs: list[JobSpec],
    job_records: list[dict[str, Any]],
    final_view: SchedulerStateView,
    activity_seconds_by_tenant: dict[str, float],
    tenants: tuple[str, ...],
) -> dict[str, dict[str, Any]]:
    submitted = Counter(spec.tenant_id for spec in specs)
    succeeded = Counter(
        record["tenant_id"]
        for record in job_records
        if record["status"] == STATUS_SUCCEEDED
    )
    grants = dict(final_view.counters.grants_by_user)
    completions = dict(final_view.counters.completions_by_user)
    permit_held = dict(final_view.counters.permit_held_seconds_by_user)
    activity_seconds = dict(activity_seconds_by_tenant)
    totals = {
        "submitted": sum(submitted.values()),
        "grants": sum(grants.values()),
        "completions": sum(completions.values()),
        "succeeded": sum(succeeded.values()),
        "permit_held_seconds": sum(permit_held.values()),
        "activity_execution_seconds": sum(activity_seconds.values()),
    }

    def share(value: float, total: float) -> float:
        return round(value / total, 6) if total > 0 else 0.0

    result: dict[str, dict[str, Any]] = {}
    for tenant in tenants:
        result[tenant] = {
            "submitted": submitted.get(tenant, 0),
            "submitted_share": share(
                submitted.get(tenant, 0), totals["submitted"]
            ),
            "grants": grants.get(tenant, 0),
            "grants_share": share(grants.get(tenant, 0), totals["grants"]),
            "completions": completions.get(tenant, 0),
            "completions_share": share(
                completions.get(tenant, 0), totals["completions"]
            ),
            "succeeded": succeeded.get(tenant, 0),
            "succeeded_share": share(
                succeeded.get(tenant, 0), totals["succeeded"]
            ),
            "permit_held_seconds": round(permit_held.get(tenant, 0.0), 6),
            "permit_held_share": share(
                permit_held.get(tenant, 0.0), totals["permit_held_seconds"]
            ),
            "activity_execution_seconds": round(
                activity_seconds.get(tenant, 0.0), 6
            ),
            "activity_execution_share": share(
                activity_seconds.get(tenant, 0.0),
                totals["activity_execution_seconds"],
            ),
        }
    return result


def _phase_summary(
    settings: ExperimentSettings,
    specs: list[JobSpec],
    job_records: list[dict[str, Any]],
    samples: list[fault_harness.SchedulerSample],
    slot_events: list[fault_harness.SlotEvent],
    intervals: list[tuple[float, float, str, str, str | None, int | None]],
    run_start_wall: float,
) -> dict[str, dict[str, Any]]:
    specs_by_job = {spec.job_id: spec for spec in specs}
    phase_names = [phase.name for phase in settings.phases] + ["drain"]
    result: dict[str, dict[str, Any]] = {}
    for phase_name in phase_names:
        phase_samples = [
            sample
            for sample in samples
            if _phase_for_time(sample.timestamp - run_start_wall, settings.phases)
            == phase_name
        ]
        queue_lengths = [sample.queue_length for sample in phase_samples]
        active_totals = [sample.active_total for sample in phase_samples]
        executing = [
            _executing_at(sample.timestamp, intervals) for sample in phase_samples
        ]
        oldest_ages = [
            sample.oldest_queued_age_seconds or 0.0 for sample in phase_samples
        ]
        phase_jobs = [
            record for record in job_records if record["phase"] == phase_name
        ]
        phase_grants = [
            event
            for event in slot_events
            if event.event == "slot_granted"
            and event.job_id is not None
            and specs_by_job.get(event.job_id) is not None
            and specs_by_job[event.job_id].phase == phase_name
        ]
        waits = [
            float(event.wait_seconds)
            for event in phase_grants
            if event.wait_seconds is not None
        ]
        completed_during = 0
        succeeded_during = 0
        for record in job_records:
            completed_epoch = record.get("completed_epoch")
            if completed_epoch is None:
                continue
            completed_rel = float(completed_epoch) - run_start_wall
            if _phase_for_time(completed_rel, settings.phases) != phase_name:
                continue
            completed_during += 1
            if record["status"] == STATUS_SUCCEEDED:
                succeeded_during += 1
        result[phase_name] = {
            "samples": len(phase_samples),
            "max_queue_length": max(queue_lengths, default=0),
            "mean_queue_length": (
                round(sum(queue_lengths) / len(queue_lengths), 6)
                if queue_lengths
                else 0.0
            ),
            "max_active_total": max(active_totals, default=0),
            "max_executing_activities": max(executing, default=0),
            "max_oldest_queued_age_seconds": round(
                max(oldest_ages, default=0.0), 6
            ),
            "submitted": len(phase_jobs),
            "completed": sum(
                1
                for record in phase_jobs
                if record["status"] in TERMINAL_STATUSES
            ),
            "succeeded": sum(
                1
                for record in phase_jobs
                if record["status"] == STATUS_SUCCEEDED
            ),
            "completed_during_phase": completed_during,
            "succeeded_during_phase": succeeded_during,
            "rejected": sum(1 for record in phase_jobs if record["rejected"]),
            "deadline_expired": sum(
                1 for record in phase_jobs if record["deadline_expired"]
            ),
            "grants": len(phase_grants),
            "max_wait_seconds": round(max(waits, default=0.0), 6),
        }
    return result



def _assertions(
    *,
    settings: ExperimentSettings,
    config: SchedulerConfig,
    policy: str,
    specs: list[JobSpec],
    results: list[tuple[SubmittedJob, Any, BaseException | None]],
    final_view: SchedulerStateView,
    samples: list[fault_harness.SchedulerSample],
    max_executing_activities: int,
    publication_rows: list[dict[str, str]],
    duplicate_logical_publications: int,
    duplicate_publication_commits: int,
    succeeded_jobs: int,
    rejected_jobs: int,
) -> list[dict[str, Any]]:
    assertions: list[dict[str, Any]] = []

    def check(name: str, passed: bool, detail: Any) -> None:
        assertions.append(
            {"name": name, "passed": bool(passed), "detail": detail}
        )

    all_terminal = all(
        result is not None and getattr(result, "status", None) in TERMINAL_STATUSES
        for _, result, _ in results
    )
    check(
        "all_jobs_terminal",
        all_terminal,
        {"jobs": len(specs), "results": len(results)},
    )
    max_active_total = max(
        [final_view.counters.max_active_total]
        + [sample.active_total for sample in samples]
    )
    check(
        "max_active_total_within_total_limit",
        max_active_total <= settings.total_limit,
        {
            "max_active_total": max_active_total,
            "total_limit": settings.total_limit,
        },
    )
    max_active_by_user = dict(final_view.counters.max_active_by_user)
    for sample in samples:
        for tenant, count in sample.active_by_user.items():
            max_active_by_user[tenant] = max(
                max_active_by_user.get(tenant, 0), count
            )
    check(
        "max_active_by_user_within_per_user_limit",
        all(
            count <= settings.per_user_limit
            for count in max_active_by_user.values()
        ),
        {
            "max_active_by_user": max_active_by_user,
            "per_user_limit": settings.per_user_limit,
        },
    )
    check(
        "max_executing_activities_within_total_limit",
        max_executing_activities <= settings.total_limit,
        {
            "max_executing_activities": max_executing_activities,
            "total_limit": settings.total_limit,
        },
    )
    check(
        "no_duplicate_logical_publications",
        duplicate_logical_publications == 0,
        {"duplicate_logical_publications": duplicate_logical_publications},
    )
    check(
        "no_duplicate_publication_commits",
        duplicate_publication_commits == 0,
        {"duplicate_publication_commits": duplicate_publication_commits},
    )
    check(
        "publication_rows_match_succeeded_jobs",
        len(publication_rows) == succeeded_jobs,
        {
            "publication_rows": len(publication_rows),
            "succeeded_jobs": succeeded_jobs,
        },
    )
    check(
        "rejected_jobs_match_scheduler_counter",
        rejected_jobs == final_view.counters.rejected_total,
        {
            "rejected_jobs": rejected_jobs,
            "rejected_total": final_view.counters.rejected_total,
        },
    )
    check(
        "scheduler_processed_all_job_finished",
        final_view.counters.completed_jobs_total == len(specs),
        {
            "completed_jobs_total": final_view.counters.completed_jobs_total,
            "jobs": len(specs),
        },
    )
    check(
        "grants_total_matches_grants_by_user",
        final_view.counters.grants_total
        == sum(final_view.counters.grants_by_user.values()),
        {
            "grants_total": final_view.counters.grants_total,
            "grants_by_user": dict(final_view.counters.grants_by_user),
        },
    )
    check(
        "policy_matches",
        final_view.config.policy == policy,
        {"policy": final_view.config.policy, "requested": policy},
    )
    check(
        "config_matches",
        final_view.config == config,
        {"config": dataclasses.asdict(final_view.config)},
    )
    return assertions



# ---------------------------------------------------------------------------
# One experiment run
# ---------------------------------------------------------------------------


async def run_one(
    client: Client,
    settings: ExperimentSettings,
    *,
    seed: int,
    policy: str,
    experiment_run_id: str,
) -> dict[str, Any]:
    run_id = f"{experiment_run_id}-{policy}-s{seed}"
    task_queue = f"exp-p3-{run_id}-{uuid.uuid4().hex[:6]}"
    scheduler_id = scheduler_workflow_id(task_queue)
    run_work_dir = settings.work_dir / run_id
    storage_root = run_work_dir / "storage"
    event_log = run_work_dir / "events.jsonl"
    config_path = run_work_dir / "harness-config.json"
    ready_file = run_work_dir / "worker-ready.json"
    run_work_dir.mkdir(parents=True, exist_ok=True)
    storage_root.mkdir(parents=True, exist_ok=True)

    config = SchedulerConfig(
        total_limit=settings.total_limit,
        per_user_limit=settings.per_user_limit,
        queue_limit=settings.queue_limit,
        policy=policy,
        tick_seconds=settings.tick_seconds,
    )
    specs = generate_stream(
        seed,
        run_id=run_id,
        phases=settings.phases,
        tenants=settings.tenants,
        heavy_tenant=settings.heavy_tenant,
        heavy_share=settings.heavy_share,
    )
    harness = build_harness(
        specs,
        event_log=event_log,
        label=run_id,
        short_step_seconds=settings.short_step_seconds,
        long_step_seconds=settings.long_step_seconds,
    )
    fault_harness.write_harness_config(config_path, harness)
    worker_settings = {
        "role": "activity",
        "max_concurrent_activities": settings.max_concurrent_activities,
        "max_concurrent_workflow_tasks": settings.max_concurrent_workflow_tasks,
        "workflow_worker": (
            "in-process (AgentJobWorkflow + SchedulerWorkflow, no activities)"
        ),
    }
    started_at_utc = _utc_now()
    process = fault_harness.spawn_worker_process(
        address=settings.address,
        task_queue=task_queue,
        storage_root=storage_root,
        config_path=config_path,
        label=f"{run_id}-activity",
        ready_file=ready_file,
        role="activity",
        max_concurrent_activities=settings.max_concurrent_activities,
        max_concurrent_workflow_tasks=settings.max_concurrent_workflow_tasks,
    )
    part3 = fault_harness.Part3Harness(
        harness=harness, config=config, sample_interval=settings.sample_interval
    )
    submitted: list[SubmittedJob] = []
    results: list[tuple[SubmittedJob, Any, BaseException | None]] = []
    final_view: SchedulerStateView | None = None
    scheduler_history: dict[str, Any] = {}
    workflow_logs: list[dict[str, Any]] = []
    run_start_wall = 0.0
    run_start_mono = 0.0
    try:
        await _wait_ready(
            ready_file, process, description=f"{run_id}: activity worker"
        )
        with _capture_workflow_logs() as capture:
            async with Worker(
                client,
                task_queue=task_queue,
                workflows=[AgentJobWorkflow, SchedulerWorkflow],
                activities=[],
                max_concurrent_workflow_tasks=(
                    settings.max_concurrent_workflow_tasks
                ),
            ), part3:
                sid = await part3.start(
                    client, task_queue, config, scheduler_id=scheduler_id
                )
                await fault_harness.wait_until(
                    lambda: part3.view_where(lambda view: True),
                    timeout=30,
                    description=f"{run_id}: scheduler query",
                )
                run_start_mono = time.monotonic()
                run_start_wall = time.time()
                for spec in specs:
                    target = run_start_mono + spec.arrival_offset
                    delay = target - time.monotonic()
                    if delay > 0:
                        await asyncio.sleep(delay)
                    job = build_job(
                        spec,
                        scheduler_id=sid,
                        deadline_seconds=settings.deadline_seconds,
                    )
                    submitted_mono = time.monotonic()
                    submitted_epoch = time.time()
                    submitted_utc = _utc_now()
                    creation = await create_job(
                        client, job, task_queue=task_queue
                    )
                    submitted.append(
                        SubmittedJob(
                            spec=spec,
                            handle=creation.handle,
                            submitted_mono=submitted_mono,
                            submitted_epoch=submitted_epoch,
                            submitted_utc=submitted_utc,
                            duplicate=creation.duplicate,
                        )
                    )
                results = await asyncio.wait_for(
                    asyncio.gather(
                        *(_await_result(item) for item in submitted)
                    ),
                    timeout=settings.run_timeout,
                )
                final_view = await fault_harness.wait_until(
                    lambda: part3.view_where(
                        lambda view: view.active_total == 0
                        and view.queue_length == 0
                        and view.counters.completed_jobs_total >= len(specs)
                    ),
                    timeout=60,
                    description=f"{run_id}: scheduler drained",
                )
                scheduler_history = await _scheduler_history(client, sid)
                with contextlib.suppress(Exception):
                    await client.get_workflow_handle(sid).terminate(
                        "part3 experiment run complete"
                    )
            workflow_logs = list(capture.records)
    finally:
        await part3.stop()
        await _kill(process)
    finished_at_utc = _utc_now()
    activity_records = fault_harness.read_events(event_log)
    harness.recorder.events.extend(activity_records)
    publication_rows = fault_harness.publication_rows(
        storage_root / "reports" / "publications.db"
    )
    publication_artifacts = _count_files(
        storage_root / "reports" / "publications"
    )
    assert final_view is not None
    intervals = part3.activity_intervals()
    specs_by_job = {spec.job_id: spec for spec in specs}
    waiting_observations = _permit_observations(part3.slot_events, specs_by_job)
    step_start_observations = _step_start_observations(
        part3.slot_events, specs_by_job, activity_records
    )
    job_records = _job_records(
        submitted,
        results,
        workflow_logs,
        activity_records,
        part3.slot_events,
        intervals,
    )
    tenant_by_job = {spec.job_id: spec.tenant_id for spec in specs}
    activity_seconds_by_tenant = part3.activity_execution_seconds_by_tenant(
        tenant_by_job
    )
    share_by_user = _share_by_user(
        specs,
        job_records,
        final_view,
        activity_seconds_by_tenant,
        settings.tenants,
    )
    phase_summary = _phase_summary(
        settings,
        specs,
        job_records,
        part3.samples,
        part3.slot_events,
        intervals,
        run_start_wall,
    )
    succeeded_jobs = sum(
        1 for job in job_records if job["status"] == STATUS_SUCCEEDED
    )
    terminal_jobs = sum(
        1 for job in job_records if job["status"] in TERMINAL_STATUSES
    )
    rejected_jobs = sum(1 for job in job_records if job["rejected"])
    deadline_expired_jobs = sum(
        1 for job in job_records if job["deadline_expired"]
    )
    cancelled_jobs = sum(
        1 for job in job_records if job["status"] == STATUS_CANCELLED
    )
    failed_other_jobs = sum(
        1
        for job in job_records
        if job["status"] == STATUS_FAILED and not job["rejected"]
    )
    first_submission_epoch = min(
        (item.submitted_epoch for item in submitted), default=run_start_wall
    )
    last_completion_epoch = max(
        (
            float(job["completed_epoch"])
            for job in job_records
            if job.get("completed_epoch") is not None
        ),
        default=first_submission_epoch,
    )
    duration_seconds = round(
        max(0.0, last_completion_epoch - first_submission_epoch), 6
    )
    succeeded_per_second = (
        round(succeeded_jobs / duration_seconds, 6)
        if duration_seconds > 0
        else None
    )
    terminal_per_second = (
        round(terminal_jobs / duration_seconds, 6)
        if duration_seconds > 0
        else None
    )
    max_wait_seconds = max(
        (
            float(event.wait_seconds)
            for event in part3.slot_events
            if event.event == "slot_granted" and event.wait_seconds is not None
        ),
        default=0.0,
    )
    max_oldest_queued_age = max(
        (
            sample.oldest_queued_age_seconds or 0.0
            for sample in part3.samples
        ),
        default=0.0,
    )
    max_executing_activities = part3.max_executing_activities()
    publication_key_counts = Counter(
        row["idempotency_key"] for row in publication_rows
    )
    duplicate_logical_publications = sum(
        1 for count in publication_key_counts.values() if count > 1
    )
    duplicate_publication_commits = sum(
        1
        for record in activity_records
        if record.event == "committed"
        and record.data.get("duplicate") is True
    )
    attempt_counts: Counter[str] = Counter()
    for job in job_records:
        attempt_counts.update(job["attempts"])
    sample_records = [
        {
            "timestamp": sample.timestamp,
            "timestamp_utc": _epoch_utc(sample.timestamp),
            "t_rel": round(sample.timestamp - run_start_wall, 3),
            "phase": _phase_for_time(
                sample.timestamp - run_start_wall, settings.phases
            ),
            "active_total": sample.active_total,
            "active_by_user": dict(sample.active_by_user),
            "queue_length": sample.queue_length,
            "oldest_queued_age_seconds": sample.oldest_queued_age_seconds,
            "executing_activities": _executing_at(
                sample.timestamp, intervals
            ),
            "grants_total": sample.grants_total,
            "released_total": sample.released_total,
            "rejected_total": sample.rejected_total,
            "completed_jobs_total": sample.completed_jobs_total,
            "max_active_total": sample.max_active_total,
            "max_queue_length": sample.max_queue_length,
            "max_wait_seconds": sample.max_wait_seconds,
            "max_observed_queue_age_seconds": (
                sample.max_observed_queue_age_seconds
            ),
            "policy": sample.policy,
        }
        for sample in part3.samples
    ]
    assertions = _assertions(
        settings=settings,
        config=config,
        policy=policy,
        specs=specs,
        results=results,
        final_view=final_view,
        samples=part3.samples,
        max_executing_activities=max_executing_activities,
        publication_rows=publication_rows,
        duplicate_logical_publications=duplicate_logical_publications,
        duplicate_publication_commits=duplicate_publication_commits,
        succeeded_jobs=succeeded_jobs,
        rejected_jobs=rejected_jobs,
    )
    assertions_passed = sum(1 for item in assertions if item["passed"])
    assertions_failed = len(assertions) - assertions_passed
    raw_dir = settings.output_dir / "raw" / run_id
    record = {
        "run_id": run_id,
        "experiment_run_id": experiment_run_id,
        "seed": seed,
        "policy": policy,
        "task_queue": task_queue,
        "scheduler_id": scheduler_id,
        "config": dataclasses.asdict(config),
        "worker_settings": worker_settings,
        "started_at_utc": started_at_utc,
        "finished_at_utc": finished_at_utc,
        "run_start_utc": _epoch_utc(run_start_wall),
        "duration_seconds": duration_seconds,
        "jobs_submitted": len(specs),
        "jobs_terminal": terminal_jobs,
        "jobs_succeeded": succeeded_jobs,
        "jobs_rejected": rejected_jobs,
        "jobs_deadline_expired": deadline_expired_jobs,
        "jobs_cancelled": cancelled_jobs,
        "jobs_failed_other": failed_other_jobs,
        "throughput": {
            "first_submission_epoch": first_submission_epoch,
            "last_completion_epoch": last_completion_epoch,
            "duration_seconds": duration_seconds,
            "succeeded_jobs": succeeded_jobs,
            "terminal_jobs": terminal_jobs,
            "succeeded_jobs_per_second": succeeded_per_second,
            "terminal_jobs_per_second": terminal_per_second,
        },
        "waiting_by_user_class": _group_stats(
            waiting_observations, "wait_seconds"
        ),
        "waiting_by_class": _group_stats_by(
            waiting_observations, "wait_seconds", "job_class"
        ),
        "waiting_by_user": _group_stats_by(
            waiting_observations, "wait_seconds", "tenant_id"
        ),
        "waiting_observations": waiting_observations,
        "step_start_latency_by_user_class": _group_stats(
            step_start_observations, "step_start_latency_seconds"
        ),
        "step_start_observations": step_start_observations,
        "max_wait_seconds": round(max_wait_seconds, 6),
        "max_wait_seconds_by_user": dict(
            final_view.counters.max_wait_seconds_by_user
        ),
        "max_oldest_queued_age_seconds": round(max_oldest_queued_age, 6),
        "max_observed_queue_age_seconds": round(
            final_view.counters.max_observed_queue_age_seconds, 6
        ),
        "rejected": {
            "jobs": rejected_jobs,
            "by_user": dict(
                Counter(
                    job["tenant_id"] for job in job_records if job["rejected"]
                )
            ),
            "rejected_total": final_view.counters.rejected_total,
            "rejected_at_step_0": final_view.counters.rejected_at_step_0,
            "rejected_later": final_view.counters.rejected_later,
            "rejected_by_user": dict(final_view.counters.rejections_by_user),
        },
        "deadline_expired": {
            "jobs": deadline_expired_jobs,
            "by_user": dict(
                Counter(
                    job["tenant_id"]
                    for job in job_records
                    if job["deadline_expired"]
                )
            ),
            "while_queued": sum(
                1
                for job in job_records
                if job["deadline_expired_while_queued"]
            ),
            "later": sum(
                1
                for job in job_records
                if job["deadline_expired"]
                and not job["deadline_expired_while_queued"]
            ),
        },
        "share_by_user": share_by_user,
        "phase_summary": phase_summary,
        "publication": {
            "rows": len(publication_rows),
            "artifacts": publication_artifacts,
            "duplicate_logical_publications": duplicate_logical_publications,
            "duplicate_publication_commits": duplicate_publication_commits,
        },
        "event_counts": {
            "submitted": 0,
            "accepted": 0,
            "duplicate": 0,
            "late": 0,
            "invalid": 0,
        },
        "attempt_counts": dict(attempt_counts),
        "scheduler_final": dataclasses.asdict(final_view),
        "scheduler_history": scheduler_history,
        "samples_summary": {
            "count": len(part3.samples),
            "max_queue_length": max(
                (sample.queue_length for sample in part3.samples), default=0
            ),
            "max_active_total": max(
                (sample.active_total for sample in part3.samples), default=0
            ),
            "max_executing_activities": max_executing_activities,
            "max_oldest_queued_age_seconds": round(max_oldest_queued_age, 6),
        },
        "jobs": job_records,
        "assertions": assertions,
        "assertions_passed": assertions_passed,
        "assertions_failed": assertions_failed,
        "token_usage": SIMULATED_TOKEN_USAGE,
        "monetary_cost": MONETARY_COST,
        "temporal_fairness": TEMPORAL_FAIRNESS_NOTE,
        "raw_files": {
            "run": f"raw/{run_id}/run.json",
            "manifest": f"raw/{run_id}/manifest.json",
            "events": f"raw/{run_id}/events.jsonl",
            "workflow_logs": f"raw/{run_id}/workflow-logs.jsonl",
            "scheduler_samples": f"raw/{run_id}/scheduler-samples.jsonl",
            "history": f"raw/{run_id}/history.json",
            "harness_config": f"raw/{run_id}/harness-config.json",
            "scheduler_final": f"raw/{run_id}/scheduler-final.json",
        },
    }
    _write_json(raw_dir / "run.json", record)
    _write_json(raw_dir / "manifest.json", manifest_records(specs))
    _write_jsonl(raw_dir / "workflow-logs.jsonl", workflow_logs)
    _write_jsonl(raw_dir / "scheduler-samples.jsonl", sample_records)
    _write_json(raw_dir / "history.json", scheduler_history)
    _write_json(raw_dir / "harness-config.json", harness.config_dict())
    _write_json(raw_dir / "scheduler-final.json", dataclasses.asdict(final_view))
    if event_log.is_file():
        shutil.copyfile(event_log, raw_dir / "events.jsonl")
    return record



# ---------------------------------------------------------------------------
# Aggregation and output files
# ---------------------------------------------------------------------------


def _aggregate_runs(runs: list[dict[str, Any]]) -> dict[str, Any]:
    by_policy: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for run in runs:
        by_policy[str(run["policy"])].append(run)
    aggregate: dict[str, Any] = {}
    for policy, policy_runs in sorted(by_policy.items()):
        waiting_observations = [
            item
            for run in policy_runs
            for item in run.get("waiting_observations", [])
        ]
        step_start_observations = [
            item
            for run in policy_runs
            for item in run.get("step_start_observations", [])
        ]
        max_wait_by_user: dict[str, float] = {}
        for run in policy_runs:
            for tenant, value in (
                run.get("max_wait_seconds_by_user") or {}
            ).items():
                max_wait_by_user[tenant] = max(
                    max_wait_by_user.get(tenant, 0.0), float(value)
                )
        rejected_by_user: Counter[str] = Counter()
        deadline_by_user: Counter[str] = Counter()
        for run in policy_runs:
            rejected_by_user.update(run["rejected"]["by_user"])
            deadline_by_user.update(run["deadline_expired"]["by_user"])
        share_keys = (
            "submitted",
            "grants",
            "completions",
            "succeeded",
            "permit_held_seconds",
            "activity_execution_seconds",
        )
        share_totals: dict[str, dict[str, float]] = defaultdict(
            lambda: defaultdict(float)
        )
        for run in policy_runs:
            for tenant, values in run["share_by_user"].items():
                for key in share_keys:
                    share_totals[tenant][key] += float(values.get(key, 0.0))
        totals = {
            key: sum(values[key] for values in share_totals.values())
            for key in share_keys
        }
        share_by_user: dict[str, dict[str, Any]] = {}
        for tenant, values in share_totals.items():
            entry: dict[str, Any] = {
                key: round(values[key], 6) for key in share_keys
            }
            for key in share_keys:
                entry[f"{key}_share"] = (
                    round(values[key] / totals[key], 6)
                    if totals[key] > 0
                    else 0.0
                )
            share_by_user[tenant] = entry
        phase_names = sorted(
            {phase for run in policy_runs for phase in run["phase_summary"]}
        )
        phase_summary: dict[str, dict[str, Any]] = {}
        for phase in phase_names:
            phase_runs = [
                run["phase_summary"][phase]
                for run in policy_runs
                if phase in run["phase_summary"]
            ]
            phase_summary[phase] = {
                "runs": len(phase_runs),
                "samples": sum(item["samples"] for item in phase_runs),
                "max_queue_length": max(
                    (item["max_queue_length"] for item in phase_runs), default=0
                ),
                "mean_queue_length": round(
                    sum(item["mean_queue_length"] for item in phase_runs)
                    / len(phase_runs),
                    6,
                )
                if phase_runs
                else 0.0,
                "max_active_total": max(
                    (item["max_active_total"] for item in phase_runs), default=0
                ),
                "max_executing_activities": max(
                    (item["max_executing_activities"] for item in phase_runs),
                    default=0,
                ),
                "max_oldest_queued_age_seconds": round(
                    max(
                        (
                            item["max_oldest_queued_age_seconds"]
                            for item in phase_runs
                        ),
                        default=0.0,
                    ),
                    6,
                ),
                "submitted": sum(item["submitted"] for item in phase_runs),
                "completed": sum(item["completed"] for item in phase_runs),
                "succeeded": sum(item["succeeded"] for item in phase_runs),
                "completed_during_phase": sum(
                    item["completed_during_phase"] for item in phase_runs
                ),
                "succeeded_during_phase": sum(
                    item["succeeded_during_phase"] for item in phase_runs
                ),
                "rejected": sum(item["rejected"] for item in phase_runs),
                "deadline_expired": sum(
                    item["deadline_expired"] for item in phase_runs
                ),
                "grants": sum(item["grants"] for item in phase_runs),
                "max_wait_seconds": round(
                    max(
                        (item["max_wait_seconds"] for item in phase_runs),
                        default=0.0,
                    ),
                    6,
                ),
            }
        total_duration = sum(run["duration_seconds"] for run in policy_runs)
        total_succeeded = sum(run["jobs_succeeded"] for run in policy_runs)
        total_terminal = sum(run["jobs_terminal"] for run in policy_runs)
        aggregate[policy] = {
            "runs": [run["run_id"] for run in policy_runs],
            "seeds": sorted({run["seed"] for run in policy_runs}),
            "waiting_by_user_class": _group_stats(
                waiting_observations, "wait_seconds"
            ),
            "waiting_by_class": _group_stats_by(
                waiting_observations, "wait_seconds", "job_class"
            ),
            "waiting_by_user": _group_stats_by(
                waiting_observations, "wait_seconds", "tenant_id"
            ),
            "step_start_latency_by_user_class": _group_stats(
                step_start_observations, "step_start_latency_seconds"
            ),
            "max_wait_seconds": round(
                max(
                    (run["max_wait_seconds"] for run in policy_runs),
                    default=0.0,
                ),
                6,
            ),
            "max_wait_seconds_by_user": {
                tenant: round(value, 6)
                for tenant, value in sorted(max_wait_by_user.items())
            },
            "max_oldest_queued_age_seconds": round(
                max(
                    (
                        run["max_oldest_queued_age_seconds"]
                        for run in policy_runs
                    ),
                    default=0.0,
                ),
                6,
            ),
            "max_observed_queue_age_seconds": round(
                max(
                    (
                        run["max_observed_queue_age_seconds"]
                        for run in policy_runs
                    ),
                    default=0.0,
                ),
                6,
            ),
            "throughput": {
                "total_succeeded": total_succeeded,
                "total_terminal": total_terminal,
                "total_duration_seconds": round(total_duration, 6),
                "pooled_succeeded_jobs_per_second": (
                    round(total_succeeded / total_duration, 6)
                    if total_duration > 0
                    else None
                ),
                "pooled_terminal_jobs_per_second": (
                    round(total_terminal / total_duration, 6)
                    if total_duration > 0
                    else None
                ),
                "mean_succeeded_jobs_per_second": round(
                    sum(
                        run["throughput"]["succeeded_jobs_per_second"] or 0.0
                        for run in policy_runs
                    )
                    / len(policy_runs),
                    6,
                ),
                "mean_terminal_jobs_per_second": round(
                    sum(
                        run["throughput"]["terminal_jobs_per_second"] or 0.0
                        for run in policy_runs
                    )
                    / len(policy_runs),
                    6,
                ),
            },
            "rejected": {
                "jobs": sum(run["rejected"]["jobs"] for run in policy_runs),
                "by_user": dict(sorted(rejected_by_user.items())),
                "rejected_total": sum(
                    run["rejected"]["rejected_total"] for run in policy_runs
                ),
                "rejected_at_step_0": sum(
                    run["rejected"]["rejected_at_step_0"]
                    for run in policy_runs
                ),
                "rejected_later": sum(
                    run["rejected"]["rejected_later"] for run in policy_runs
                ),
            },
            "deadline_expired": {
                "jobs": sum(
                    run["deadline_expired"]["jobs"] for run in policy_runs
                ),
                "by_user": dict(sorted(deadline_by_user.items())),
                "while_queued": sum(
                    run["deadline_expired"]["while_queued"]
                    for run in policy_runs
                ),
                "later": sum(
                    run["deadline_expired"]["later"] for run in policy_runs
                ),
            },
            "share_by_user": share_by_user,
            "phase_summary": phase_summary,
            "publication": {
                "rows": sum(
                    run["publication"]["rows"] for run in policy_runs
                ),
                "artifacts": sum(
                    run["publication"]["artifacts"] for run in policy_runs
                ),
                "duplicate_logical_publications": sum(
                    run["publication"]["duplicate_logical_publications"]
                    for run in policy_runs
                ),
                "duplicate_publication_commits": sum(
                    run["publication"]["duplicate_publication_commits"]
                    for run in policy_runs
                ),
            },
            "assertions": {
                "passed": sum(
                    run["assertions_passed"] for run in policy_runs
                ),
                "failed": sum(
                    run["assertions_failed"] for run in policy_runs
                ),
                "all_passed": all(
                    run["assertions_failed"] == 0 for run in policy_runs
                ),
            },
        }
    return aggregate



def _write_outputs(
    output_dir: Path,
    experiment: dict[str, Any],
    runs: list[dict[str, Any]],
) -> dict[str, str]:
    aggregate = _aggregate_runs(runs)
    payload = {
        "experiment": experiment,
        "runs": runs,
        "aggregate": aggregate,
    }
    _write_json(output_dir / "part3-runs.json", payload)
    run_rows: list[dict[str, Any]] = []
    waiting_rows: list[dict[str, Any]] = []
    share_rows: list[dict[str, Any]] = []
    phase_rows: list[dict[str, Any]] = []
    job_rows: list[dict[str, Any]] = []
    for run in runs:
        counters = run["scheduler_final"]["counters"]
        run_rows.append(
            {
                "run_id": run["run_id"],
                "policy": run["policy"],
                "seed": run["seed"],
                "task_queue": run["task_queue"],
                "scheduler_id": run["scheduler_id"],
                "total_limit": run["config"]["total_limit"],
                "per_user_limit": run["config"]["per_user_limit"],
                "queue_limit": run["config"]["queue_limit"],
                "tick_seconds": run["config"]["tick_seconds"],
                "max_concurrent_activities": run["worker_settings"][
                    "max_concurrent_activities"
                ],
                "max_concurrent_workflow_tasks": run["worker_settings"][
                    "max_concurrent_workflow_tasks"
                ],
                "jobs_submitted": run["jobs_submitted"],
                "jobs_terminal": run["jobs_terminal"],
                "jobs_succeeded": run["jobs_succeeded"],
                "jobs_rejected": run["jobs_rejected"],
                "jobs_deadline_expired": run["jobs_deadline_expired"],
                "jobs_cancelled": run["jobs_cancelled"],
                "jobs_failed_other": run["jobs_failed_other"],
                "duration_seconds": run["duration_seconds"],
                "succeeded_jobs_per_second": run["throughput"][
                    "succeeded_jobs_per_second"
                ],
                "terminal_jobs_per_second": run["throughput"][
                    "terminal_jobs_per_second"
                ],
                "max_wait_seconds": run["max_wait_seconds"],
                "max_oldest_queued_age_seconds": run[
                    "max_oldest_queued_age_seconds"
                ],
                "max_observed_queue_age_seconds": run[
                    "max_observed_queue_age_seconds"
                ],
                "max_active_total": counters["max_active_total"],
                "max_active_by_user": json.dumps(
                    counters["max_active_by_user"], sort_keys=True
                ),
                "max_queue_length": counters["max_queue_length"],
                "max_executing_activities": run["samples_summary"][
                    "max_executing_activities"
                ],
                "grants_total": counters["grants_total"],
                "rejected_total": run["rejected"]["rejected_total"],
                "rejected_at_step_0": run["rejected"]["rejected_at_step_0"],
                "rejected_later": run["rejected"]["rejected_later"],
                "duplicate_requests_total": counters[
                    "duplicate_requests_total"
                ],
                "duplicate_releases_total": counters[
                    "duplicate_releases_total"
                ],
                "publication_rows": run["publication"]["rows"],
                "duplicate_logical_publications": run["publication"][
                    "duplicate_logical_publications"
                ],
                "duplicate_publication_commits": run["publication"][
                    "duplicate_publication_commits"
                ],
                "token_usage": run["token_usage"],
                "monetary_cost": run["monetary_cost"],
                "assertions_passed": run["assertions_passed"],
                "assertions_failed": run["assertions_failed"],
                "run_json_path": run["raw_files"]["run"],
            }
        )
        for tenant, classes in run["waiting_by_user_class"].items():
            for job_class, scopes in classes.items():
                for scope, stats in scopes.items():
                    waiting_rows.append(
                        {
                            "run_id": run["run_id"],
                            "policy": run["policy"],
                            "seed": run["seed"],
                            "tenant_id": tenant,
                            "job_class": job_class,
                            "scope": scope,
                            **stats,
                        }
                    )
        for tenant, values in run["share_by_user"].items():
            share_rows.append(
                {
                    "run_id": run["run_id"],
                    "policy": run["policy"],
                    "seed": run["seed"],
                    "tenant_id": tenant,
                    **values,
                }
            )
        for phase, values in run["phase_summary"].items():
            phase_rows.append(
                {
                    "run_id": run["run_id"],
                    "policy": run["policy"],
                    "seed": run["seed"],
                    "phase": phase,
                    **values,
                }
            )
        for job in run["jobs"]:
            job_rows.append(
                {
                    "run_id": run["run_id"],
                    "policy": run["policy"],
                    "seed": run["seed"],
                    "job_id": job["job_id"],
                    "index": job["index"],
                    "phase": job["phase"],
                    "tenant_id": job["tenant_id"],
                    "job_class": job["job_class"],
                    "arrival_offset": job["arrival_offset"],
                    "submitted_at_utc": job["submitted_at_utc"],
                    "job_started_at_utc": job["job_started_at_utc"],
                    "job_finished_at_utc": job["job_finished_at_utc"],
                    "completed_at_utc": job["completed_at_utc"],
                    "completion_duration_seconds": job[
                        "completion_duration_seconds"
                    ],
                    "workflow_duration_seconds": job[
                        "workflow_duration_seconds"
                    ],
                    "status": job["status"],
                    "error": job["error"],
                    "steps_completed": job["steps_completed"],
                    "total_attempts": job["total_attempts"],
                    "publication_count": job["publication_count"],
                    "duplicate_publication_count": job[
                        "duplicate_publication_count"
                    ],
                    "wait_seconds_step0": job["wait_seconds_step0"],
                    "wait_seconds_step1": job["wait_seconds_step1"],
                    "permit_held_seconds": job["permit_held_seconds"],
                    "activity_execution_seconds": job[
                        "activity_execution_seconds"
                    ],
                    "step_start_latency_step0": job[
                        "step_start_latency_step0"
                    ],
                    "step_start_latency_step1": job[
                        "step_start_latency_step1"
                    ],
                }
            )
    _write_csv(
        output_dir / "part3-runs.csv",
        run_rows,
        list(run_rows[0].keys()) if run_rows else [],
    )
    _write_csv(
        output_dir / "part3-waiting.csv",
        waiting_rows,
        [
            "run_id",
            "policy",
            "seed",
            "tenant_id",
            "job_class",
            "scope",
            "n",
            "p50",
            "p95",
            "min",
            "max",
            "mean",
        ],
    )
    _write_csv(
        output_dir / "part3-share.csv",
        share_rows,
        list(share_rows[0].keys()) if share_rows else [],
    )
    _write_csv(
        output_dir / "part3-phases.csv",
        phase_rows,
        list(phase_rows[0].keys()) if phase_rows else [],
    )
    _write_csv(
        output_dir / "part3-jobs.csv",
        job_rows,
        list(job_rows[0].keys()) if job_rows else [],
    )
    return {
        "part3-runs.json": str(output_dir / "part3-runs.json"),
        "part3-runs.csv": str(output_dir / "part3-runs.csv"),
        "part3-waiting.csv": str(output_dir / "part3-waiting.csv"),
        "part3-share.csv": str(output_dir / "part3-share.csv"),
        "part3-phases.csv": str(output_dir / "part3-phases.csv"),
        "part3-jobs.csv": str(output_dir / "part3-jobs.csv"),
    }



def _environment() -> dict[str, Any]:
    try:
        temporalio_version = importlib.metadata.version("temporalio")
    except importlib.metadata.PackageNotFoundError:
        temporalio_version = None
    return {
        "platform": platform.platform(),
        "python": sys.version.split()[0],
        "temporalio": temporalio_version,
        "temporal_fairness": TEMPORAL_FAIRNESS_NOTE,
    }


def _configuration(settings: ExperimentSettings) -> dict[str, Any]:
    return {
        "total_limit": settings.total_limit,
        "per_user_limit": settings.per_user_limit,
        "queue_limit": settings.queue_limit,
        "tick_seconds": settings.tick_seconds,
        "policies": list(settings.policies),
        "seeds": list(settings.seeds),
        "tenants": list(settings.tenants),
        "heavy_tenant": settings.heavy_tenant,
        "heavy_share": settings.heavy_share,
        "job_classes": {
            JOB_CLASSES[0]: settings.short_step_seconds,
            JOB_CLASSES[1]: settings.long_step_seconds,
        },
        "steps_per_job": STEPS_PER_JOB,
        "phases": [
            {
                "name": phase.name,
                "start": phase.start,
                "end": phase.end,
                "jobs": phase.jobs,
                "rate_jobs_per_second": round(phase.rate, 6),
            }
            for phase in settings.phases
        ],
        "jobs_per_run": sum(phase.jobs for phase in settings.phases),
        "deadline_seconds": settings.deadline_seconds,
        "sample_interval_seconds": settings.sample_interval,
        "max_concurrent_activities": settings.max_concurrent_activities,
        "max_concurrent_workflow_tasks": settings.max_concurrent_workflow_tasks,
        "worker": (
            "one Activity Worker process (worker_process.py --role activity) "
            "with max_concurrent_activities >= total_limit; in-process "
            "Workflow Worker for AgentJobWorkflow + SchedulerWorkflow"
        ),
        "activities": (
            "deterministic fake decide_next_action/execute_tool; real "
            "save_final_report/publish_report against isolated temp storage"
        ),
        "temporal_fairness": TEMPORAL_FAIRNESS_NOTE,
        "token_usage": SIMULATED_TOKEN_USAGE,
        "monetary_cost": MONETARY_COST,
    }


def _measurement_points() -> dict[str, str]:
    return {
        "waiting_time": (
            "wait_seconds = granted_at - enqueued_at, both from the scheduler "
            "Workflow's workflow.now(); enqueue = the scheduler request_permit "
            "handler records enqueued_at in _enqueue_request; grant = "
            "_grant_request records granted_at and emits slot_granted with "
            "wait_seconds. This is enqueue -> permit grant."
        ),
        "step_start_latency": (
            "first decide_next_action Activity started timestamp (Activity "
            "event log, wall clock) minus the scheduler permit_requested log "
            "timestamp (wall clock, same machine); includes queue wait + grant "
            "signal + Workflow scheduling + Activity dispatch."
        ),
        "active_steps": (
            "active_total/active_steps = granted/active permits (scheduler "
            "capacity tokens), not physically executing Activities; "
            "executing_activities is measured separately from the Activity "
            "event log (overlapping started to completed/failed/cancelled "
            "intervals)."
        ),
        "completion_duration": (
            "completed_at_utc - submitted_at_utc (UTC wall clock; completed_at "
            "is the job_finished Workflow log timestamp, submitted_at is the "
            "client submission timestamp); also workflow_duration_seconds = "
            "job_finished_at_utc - job_started_at_utc (Workflow log timestamps)."
        ),
        "throughput": (
            "succeeded_jobs / (last_completion_epoch - first_submission_epoch); "
            "terminal_jobs / (last_completion_epoch - first_submission_epoch), "
            "where first_submission_epoch is the earliest client submission and "
            "last_completion_epoch is the latest job_finished Workflow log "
            "timestamp."
        ),
        "max_waiting_time": (
            "max over slot_granted wait_seconds; also scheduler counter "
            "max_wait_seconds."
        ),
        "oldest_queued_age": (
            "oldest_queued_age_seconds from get_scheduler_state samples every "
            "sample_interval, max over samples; also scheduler counter "
            "max_observed_queue_age_seconds."
        ),
        "rejected_jobs": (
            "jobs ending FAILED with error=admission_rejected:queue_full; "
            "rejected_at_step_0 vs rejected_later from scheduler counters."
        ),
        "deadline_expired_jobs": (
            "jobs ending TIMED_OUT with error=deadline_expired; "
            "deadline_expired_while_queued = steps_completed == 0."
        ),
        "share_by_user": (
            "grants_by_user/total_grants, completions_by_user/total_completions, "
            "succeeded_by_user/total_succeeded, permit_held_seconds_by_user/"
            "total_permit_held_seconds, activity_execution_seconds_by_user/"
            "total_activity_execution_seconds."
        ),
        "publication": (
            "committed Activity records and the isolated SQLite publications "
            "table; duplicate logical publications = 0 (primary key) and "
            "duplicate commits = committed records with duplicate=True."
        ),
    }



# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--address",
        default=os.getenv("TEMPORAL_ADDRESS", "localhost:7233"),
        help="Temporal frontend address (default: TEMPORAL_ADDRESS).",
    )
    parser.add_argument(
        "--output-dir",
        default="docs/measurements",
        help="Directory for part3-runs.json/csv and raw/<run_id>/ files.",
    )
    parser.add_argument(
        "--work-dir",
        default=None,
        help="Isolated work directory (default: a fresh temp directory).",
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Experiment run id (default: reuse part3-runs.json or generate).",
    )
    parser.add_argument(
        "--repetitions",
        type=int,
        default=3,
        help="Number of seeds when --seeds is not supplied (default: 3).",
    )
    parser.add_argument(
        "--seed-base",
        type=int,
        default=DEFAULT_SEED_BASE,
        help=(
            "Base seed; seeds are base+1..base+repetitions "
            f"(default: {DEFAULT_SEED_BASE})."
        ),
    )
    parser.add_argument(
        "--seeds",
        default=None,
        help="Comma-separated explicit seeds (overrides --repetitions).",
    )
    parser.add_argument(
        "--policies",
        default=f"{POLICY_FAIR},{POLICY_FIFO}",
        help="Comma-separated scheduler policies (default: fair,fifo).",
    )
    parser.add_argument("--total-limit", type=int, default=8)
    parser.add_argument("--per-user-limit", type=int, default=2)
    parser.add_argument("--queue-limit", type=int, default=32)
    parser.add_argument("--tick-seconds", type=float, default=1.0)
    parser.add_argument("--short-step-seconds", type=float, default=1.0)
    parser.add_argument("--long-step-seconds", type=float, default=10.0)
    parser.add_argument("--deadline-seconds", type=float, default=120.0)
    parser.add_argument("--sample-interval", type=float, default=0.5)
    parser.add_argument(
        "--max-concurrent-activities",
        type=int,
        default=None,
        help="Activity Worker safety net (default: total_limit + 4).",
    )
    parser.add_argument(
        "--max-concurrent-workflow-tasks",
        type=int,
        default=None,
        help="Workflow Worker safety net (default: max(100, total_limit * 4)).",
    )
    parser.add_argument("--run-timeout", type=float, default=600.0)
    parser.add_argument(
        "--tenants",
        default=",".join(DEFAULT_TENANTS),
        help=(
            "Comma-separated tenants "
            "(default: tenant-heavy,tenant-a,tenant-b,tenant-c)."
        ),
    )
    parser.add_argument("--heavy-tenant", default=DEFAULT_HEAVY_TENANT)
    parser.add_argument("--heavy-share", type=float, default=DEFAULT_HEAVY_SHARE)
    parser.add_argument(
        "--keep-work-dir",
        action="store_true",
        help="Keep the temporary work directory after the run.",
    )
    return parser.parse_args(argv)



def _resolve_settings(args: argparse.Namespace) -> ExperimentSettings:
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    if args.work_dir:
        work_dir = Path(args.work_dir)
        work_dir.mkdir(parents=True, exist_ok=True)
        keep_work_dir = True
    else:
        work_dir = Path(tempfile.mkdtemp(prefix="part3-experiment-"))
        keep_work_dir = bool(args.keep_work_dir)
    if args.seeds:
        seeds = tuple(
            int(item.strip()) for item in args.seeds.split(",") if item.strip()
        )
    else:
        seeds = tuple(
            args.seed_base + index
            for index in range(1, args.repetitions + 1)
        )
    policies = tuple(
        item.strip() for item in args.policies.split(",") if item.strip()
    )
    for policy in policies:
        if policy not in SCHEDULER_POLICIES:
            raise SystemExit(f"unknown policy: {policy!r}")
    tenants = tuple(
        item.strip() for item in args.tenants.split(",") if item.strip()
    )
    if len(tenants) < 3:
        raise SystemExit("at least three tenants are required")
    if args.heavy_tenant not in tenants:
        raise SystemExit("heavy tenant must be one of the tenants")
    max_concurrent_activities = (
        args.max_concurrent_activities
        if args.max_concurrent_activities is not None
        else args.total_limit + 4
    )
    max_concurrent_workflow_tasks = (
        args.max_concurrent_workflow_tasks
        if args.max_concurrent_workflow_tasks is not None
        else max(100, args.total_limit * 4)
    )
    if max_concurrent_activities < args.total_limit:
        raise SystemExit(
            "max_concurrent_activities must be >= total_limit (safety net)"
        )
    run_id = args.run_id
    if run_id is None:
        existing = output_dir / "part3-runs.json"
        if existing.is_file():
            with contextlib.suppress(ValueError, OSError):
                payload = json.loads(existing.read_text(encoding="utf-8"))
                run_id = (payload.get("experiment") or {}).get("run_id")
        if not run_id:
            stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
            run_id = f"part3-{stamp}-{uuid.uuid4().hex[:6]}"
    return ExperimentSettings(
        address=args.address,
        output_dir=output_dir,
        work_dir=work_dir,
        run_id=run_id,
        seeds=seeds,
        policies=policies,
        total_limit=args.total_limit,
        per_user_limit=args.per_user_limit,
        queue_limit=args.queue_limit,
        tick_seconds=args.tick_seconds,
        short_step_seconds=args.short_step_seconds,
        long_step_seconds=args.long_step_seconds,
        deadline_seconds=args.deadline_seconds,
        sample_interval=args.sample_interval,
        max_concurrent_activities=max_concurrent_activities,
        max_concurrent_workflow_tasks=max_concurrent_workflow_tasks,
        run_timeout=args.run_timeout,
        tenants=tenants,
        heavy_tenant=args.heavy_tenant,
        heavy_share=args.heavy_share,
        phases=DEFAULT_PHASES,
        keep_work_dir=keep_work_dir,
    )



async def _run_experiment(settings: ExperimentSettings) -> int:
    client = await Client.connect(settings.address)
    started_at_utc = _utc_now()
    runs: list[dict[str, Any]] = []
    for seed in settings.seeds:
        for policy in settings.policies:
            print(
                f"[part3] run seed={seed} policy={policy} "
                f"limits={settings.total_limit}/{settings.per_user_limit}/"
                f"{settings.queue_limit}",
                flush=True,
            )
            record = await run_one(
                client,
                settings,
                seed=seed,
                policy=policy,
                experiment_run_id=settings.run_id,
            )
            runs.append(record)
            print(
                f"[part3] done {record['run_id']}: "
                f"succeeded={record['jobs_succeeded']} "
                f"rejected={record['jobs_rejected']} "
                f"deadline_expired={record['jobs_deadline_expired']} "
                f"assertions_failed={record['assertions_failed']}",
                flush=True,
            )
    existing_runs: list[dict[str, Any]] = []
    existing_experiment: dict[str, Any] = {}
    existing_path = settings.output_dir / "part3-runs.json"
    if existing_path.is_file():
        with contextlib.suppress(ValueError, OSError):
            payload = json.loads(existing_path.read_text(encoding="utf-8"))
            existing_runs = list(payload.get("runs") or [])
            existing_experiment = dict(payload.get("experiment") or {})
    merged: dict[str, dict[str, Any]] = {
        run["run_id"]: run for run in existing_runs
    }
    for run in runs:
        merged[run["run_id"]] = run
    all_runs = sorted(
        merged.values(), key=lambda run: (run["policy"], run["seed"])
    )
    all_seeds = sorted({run["seed"] for run in all_runs})
    all_policies = sorted({run["policy"] for run in all_runs})
    configuration = _configuration(settings)
    configuration["seeds"] = all_seeds
    configuration["policies"] = all_policies
    experiment = {
        **existing_experiment,
        "run_id": settings.run_id,
        "started_at_utc": existing_experiment.get(
            "started_at_utc", started_at_utc
        ),
        "finished_at_utc": _utc_now(),
        "address": settings.address,
        "environment": _environment(),
        "configuration": configuration,
        "measurement_points": _measurement_points(),
        "seeds": all_seeds,
        "policies": all_policies,
        "repetitions": len(all_seeds),
        "temporal_fairness": TEMPORAL_FAIRNESS_NOTE,
        "token_usage": SIMULATED_TOKEN_USAGE,
        "monetary_cost": MONETARY_COST,
    }
    outputs = _write_outputs(settings.output_dir, experiment, all_runs)
    failed = sum(run["assertions_failed"] for run in all_runs)
    print(
        f"[part3] wrote {len(all_runs)} runs; assertions_failed={failed}",
        flush=True,
    )
    for name, path in outputs.items():
        print(f"[part3] {name}: {path}", flush=True)
    return 0 if failed == 0 else 1


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    settings = _resolve_settings(args)
    try:
        return asyncio.run(_run_experiment(settings))
    finally:
        if not settings.keep_work_dir:
            shutil.rmtree(settings.work_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())

