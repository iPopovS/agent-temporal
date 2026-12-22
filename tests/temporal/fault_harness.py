"""Deterministic, test-only fault injection, scripts and attempt recording.

Used only by the failure/recovery tests under ``tests/temporal`` (both
in-process test Workers and the subprocess Worker
``tests/temporal/worker_process.py``). Production code under
``src/openviking_agent`` never imports this module, and no environment
variable can enable fault injection in a normal run: faults happen only when
a test explicitly builds a :class:`FaultPlan` and registers the fake
Activities from :func:`build_fake_activities` on a test Worker. With the
default empty plan the fakes behave normally and inject nothing.

The fake Activities register under the production Activity type names so the
unmodified ``AgentJobWorkflow`` calls them. ``decide_next_action`` and
``execute_tool`` are deterministic fakes (no LLM, no OpenViking, no network).
The storage Activities delegate to the real implementations so reports and
publications hit the configured local SQLite/file sink under the isolated
test storage paths.
"""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from urllib.request import url2pathname

from temporalio import activity
from temporalio.exceptions import ApplicationError

from openviking_agent.temporal.activities import (
    publish_report,
    save_draft,
    save_final_report,
)
from openviking_agent.temporal.models import (
    ACTION_CALL_TOOL,
    ACTION_COMPLETE,
    ACTION_REQUEST_APPROVAL,
    ACTIVITY_ERROR_INVALID_INPUT,
    ACTIVITY_ERROR_TOOL,
    ApprovalEvent,
    DecideInput,
    Decision,
    DecisionResult,
    DraftInput,
    DraftRef,
    EventAck,
    JobInput,
    MessageRecord,
    PublishInput,
    PublishResult,
    ReportInput,
    ReportRef,
    ToolInput,
    ToolResult,
)
from openviking_agent.temporal.workflows import AgentJobWorkflow

# Fault actions. ``error`` raises an ApplicationError before doing any work,
# ``sleep`` holds the Activity attempt for ``delay_seconds`` (used to have a
# Worker killed while the attempt is running), and ``commit_then_fail`` lets
# the real publication commit and then raises before returning the result.
FAULT_ERROR = "error"
FAULT_SLEEP = "sleep"
FAULT_COMMIT_THEN_FAIL = "commit_then_fail"
FAULT_ACTIONS = frozenset({FAULT_ERROR, FAULT_SLEEP, FAULT_COMMIT_THEN_FAIL})

SCRIPT_TOOL = "tool"
SCRIPT_COMPLETE = "complete"
SCRIPT_REQUEST_APPROVAL = "request_approval"
SCRIPT_ACTIONS = frozenset({SCRIPT_TOOL, SCRIPT_COMPLETE, SCRIPT_REQUEST_APPROVAL})


def unique_task_queue(prefix: str = "test-agent-jobs") -> str:
    """Return a task queue name unique to one test."""
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


async def wait_until(
    predicate: Any,
    *,
    timeout: float = 30.0,
    interval: float = 0.05,
    description: str = "condition",
) -> Any:
    """Poll ``predicate`` (sync or async) until it is truthy or time out."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        value = predicate()
        if inspect.isawaitable(value):
            value = await value
        if value:
            return value
        if loop.time() >= deadline:
            raise AssertionError(
                f"timed out after {timeout}s waiting for {description}"
            )
        await asyncio.sleep(interval)


@dataclass(frozen=True)
class ActivityRecord:
    """One recorded fake-Activity / Worker event."""

    event: str
    activity: str
    job_id: str | None = None
    step_number: int | None = None
    attempt: int | None = None
    activity_id: str | None = None
    pid: int | None = None
    label: str | None = None
    timestamp: float = 0.0
    data: dict[str, Any] = field(default_factory=dict)

    def to_json(self) -> str:
        return json.dumps(dataclasses.asdict(self), sort_keys=True, default=str)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> ActivityRecord:
        return cls(**payload)


class EventRecorder:
    """Attempt/step counters shared by the test's fake Activities.

    ``events`` holds records for in-process Workers; when ``path`` is set
    each record is also appended as one JSON line so events recorded by a
    subprocess Worker can be read by the test/experiment process.
    """

    def __init__(self, path: Path | None = None) -> None:
        self.path = Path(path) if path is not None else None
        self.events: list[ActivityRecord] = []
        self._lock = threading.Lock()
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)

    def record(
        self,
        event: str,
        *,
        activity: str,
        job_id: str | None = None,
        step_number: int | None = None,
        attempt: int | None = None,
        activity_id: str | None = None,
        label: str | None = None,
        **data: Any,
    ) -> ActivityRecord:
        record = ActivityRecord(
            event=event,
            activity=activity,
            job_id=job_id,
            step_number=step_number,
            attempt=attempt,
            activity_id=activity_id,
            pid=os.getpid(),
            label=label,
            timestamp=time.time(),
            data=dict(data),
        )
        line = record.to_json() + "\n"
        with self._lock:
            self.events.append(record)
            if self.path is not None:
                fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND)
                try:
                    os.write(fd, line.encode("utf-8"))
                finally:
                    os.close(fd)
        return record


def read_events(path: Path) -> list[ActivityRecord]:
    """Read the JSONL event log written by one or more test Workers."""
    path = Path(path)
    if not path.is_file():
        return []
    records: list[ActivityRecord] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            records.append(ActivityRecord.from_dict(json.loads(line)))
        except (json.JSONDecodeError, TypeError):
            # A partially written trailing line while a Worker is mid-write.
            continue
    return records


def filter_records(
    records: Iterable[ActivityRecord],
    *,
    event: str | None = None,
    activity: str | None = None,
    job_id: str | None = None,
    step_number: int | None = None,
    attempt: int | None = None,
    label: str | None = None,
) -> list[ActivityRecord]:
    """Return the records matching every supplied filter."""
    matches: list[ActivityRecord] = []
    for record in records:
        if event is not None and record.event != event:
            continue
        if activity is not None and record.activity != activity:
            continue
        if job_id is not None and record.job_id != job_id:
            continue
        if step_number is not None and record.step_number != step_number:
            continue
        if attempt is not None and record.attempt != attempt:
            continue
        if label is not None and record.label != label:
            continue
        matches.append(record)
    return matches


def attempt_numbers(
    records: Iterable[ActivityRecord],
    *,
    activity: str,
    step_number: int | None = None,
    event: str = "started",
) -> list[int]:
    """Sorted Temporal attempt numbers recorded for an Activity/step."""
    return sorted(
        record.attempt
        for record in filter_records(
            records, event=event, activity=activity, step_number=step_number
        )
        if record.attempt is not None
    )


@dataclass(frozen=True)
class FaultRule:
    """One deterministic fault rule, matched by Activity, step and attempt.

    ``attempt`` matches one exact Temporal attempt number; ``fail_attempts``
    matches the first N attempts (``attempt <= fail_attempts``); with neither
    the rule matches every attempt of the selected step.
    """

    activity: str
    action: str
    step_number: int | None = None
    attempt: int | None = None
    fail_attempts: int = 0
    delay_seconds: float = 0.0
    error_type: str = ACTIVITY_ERROR_TOOL
    message: str = "injected transient failure"
    retryable: bool = True

    def __post_init__(self) -> None:
        if self.action not in FAULT_ACTIONS:
            raise ValueError(f"unknown fault action: {self.action!r}")
        if self.attempt is not None and self.fail_attempts:
            raise ValueError("set either attempt or fail_attempts, not both")
        if self.action == FAULT_SLEEP and self.delay_seconds <= 0:
            raise ValueError("a sleep rule needs delay_seconds > 0")

    def matches(
        self, activity: str, step_number: int | None, attempt: int
    ) -> bool:
        if self.activity not in ("*", activity):
            return False
        if self.step_number is not None and self.step_number != step_number:
            return False
        if self.attempt is not None:
            return attempt == self.attempt
        if self.fail_attempts:
            return attempt <= self.fail_attempts
        return True

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> FaultRule:
        return cls(**payload)


@dataclass(frozen=True)
class FaultPlan:
    """Ordered fault rules; the first matching rule wins.

    The default plan is empty, so the fake Activities inject no faults at all.
    """

    rules: tuple[FaultRule, ...] = ()

    def match(
        self, activity: str, step_number: int | None, attempt: int
    ) -> FaultRule | None:
        for rule in self.rules:
            if rule.matches(activity, step_number, attempt):
                return rule
        return None

    @classmethod
    def from_list(cls, payloads: Iterable[dict[str, Any]]) -> FaultPlan:
        return cls(tuple(FaultRule.from_dict(item) for item in payloads))


@dataclass(frozen=True)
class DecisionScript:
    """Deterministic decision for one ``(job_id, step_number)``.

    Scripts are keyed by logical step rather than consumed from a queue, so a
    retried attempt of the same step returns the same decision (the durable
    step contract), while a lost attempt may still be computed again.
    """

    job_id: str
    step_number: int
    action: str
    tool_name: str = ""
    arguments: dict[str, Any] = field(default_factory=dict)
    call_id: str | None = None
    report: str | None = None

    def __post_init__(self) -> None:
        if self.action not in SCRIPT_ACTIONS:
            raise ValueError(f"unknown script action: {self.action!r}")

    def to_decision_result(self) -> DecisionResult:
        if self.action == SCRIPT_TOOL:
            call_id = self.call_id or f"call-{self.job_id}-{self.step_number}"
            return DecisionResult(
                decision=Decision(
                    action=ACTION_CALL_TOOL,
                    tool_name=self.tool_name,
                    arguments=dict(self.arguments),
                    tool_call_id=call_id,
                ),
                ai_message=MessageRecord(
                    role="ai",
                    content="",
                    tool_calls=[
                        {
                            "name": self.tool_name,
                            "args": dict(self.arguments),
                            "id": call_id,
                        }
                    ],
                ),
            )
        report = self.report or ""
        if self.action == SCRIPT_COMPLETE:
            return DecisionResult(
                decision=Decision(action=ACTION_COMPLETE, report=report),
                ai_message=MessageRecord(role="ai", content=report),
            )
        return DecisionResult(
            decision=Decision(
                action=ACTION_REQUEST_APPROVAL,
                draft_id=f"{self.job_id}:draft:{self.step_number}",
                report=report,
            ),
            ai_message=MessageRecord(role="ai", content=report),
        )

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> DecisionScript:
        return cls(**payload)


class DecisionScripts:
    """Lookup of deterministic decision scripts by job and logical step."""

    def __init__(self, scripts: Iterable[DecisionScript] = ()) -> None:
        self._by_step: dict[tuple[str, int], DecisionScript] = {
            (script.job_id, script.step_number): script for script in scripts
        }

    def for_step(self, job_id: str, step_number: int) -> DecisionScript:
        try:
            return self._by_step[(job_id, step_number)]
        except KeyError:
            raise ApplicationError(
                f"no scripted decision for job {job_id!r} step {step_number}",
                type=ACTIVITY_ERROR_INVALID_INPUT,
                non_retryable=True,
            ) from None

    @classmethod
    def from_list(cls, payloads: Iterable[dict[str, Any]]) -> DecisionScripts:
        return cls(DecisionScript.from_dict(item) for item in payloads)


def canonical_input(payload: Any) -> str:
    """Canonical JSON of an Activity input for retry-identity assertions."""
    return json.dumps(dataclasses.asdict(payload), sort_keys=True, default=str)


@dataclass
class Harness:
    """Test-only bundle of scripts, fault plan and attempt recorder."""

    scripts: DecisionScripts = field(default_factory=DecisionScripts)
    plan: FaultPlan = field(default_factory=FaultPlan)
    recorder: EventRecorder = field(default_factory=EventRecorder)
    tool_results: dict[tuple[str, int], str] = field(default_factory=dict)
    label: str = ""

    @classmethod
    def from_config(cls, payload: dict[str, Any]) -> Harness:
        event_log = payload.get("event_log")
        tool_results = {
            (item["job_id"], int(item["step_number"])): str(item["content"])
            for item in payload.get("tool_results", [])
        }
        return cls(
            scripts=DecisionScripts.from_list(payload.get("scripts", [])),
            plan=FaultPlan.from_list(payload.get("fault_rules", [])),
            recorder=EventRecorder(Path(event_log) if event_log else None),
            tool_results=tool_results,
            label=str(payload.get("label", "")),
        )

    def config_dict(self) -> dict[str, Any]:
        return {
            "label": self.label,
            "event_log": str(self.recorder.path) if self.recorder.path else None,
            "scripts": [
                script.to_dict() for script in self.scripts._by_step.values()
            ],
            "fault_rules": [rule.to_dict() for rule in self.plan.rules],
            "tool_results": [
                {
                    "job_id": job_id,
                    "step_number": step_number,
                    "content": content,
                }
                for (job_id, step_number), content in self.tool_results.items()
            ],
        }


def build_fake_activities(harness: Harness) -> list[Any]:
    """Build test fake Activities matching the production Activity names.

    Call once per test Worker: the closures close over ``harness`` so two
    Workers on the same task queue can have different scripts and faults.
    """
    label = harness.label or None

    def record(
        event: str,
        activity_name: str,
        info: Any,
        *,
        job_id: str,
        step_number: int,
        **data: Any,
    ) -> None:
        harness.recorder.record(
            event,
            activity=activity_name,
            job_id=job_id,
            step_number=step_number,
            attempt=info.attempt,
            activity_id=info.activity_id,
            label=label,
            **data,
        )

    def note_failure(
        activity_name: str,
        info: Any,
        job_id: str,
        step_number: int,
        exc: BaseException,
    ) -> None:
        if isinstance(exc, asyncio.CancelledError):
            record(
                "cancelled",
                activity_name,
                info,
                job_id=job_id,
                step_number=step_number,
            )
        elif isinstance(exc, ApplicationError):
            record(
                "failed",
                activity_name,
                info,
                job_id=job_id,
                step_number=step_number,
                error_type=exc.type,
                message=exc.message,
                retryable=not exc.non_retryable,
            )
        else:
            record(
                "failed",
                activity_name,
                info,
                job_id=job_id,
                step_number=step_number,
                error_type=type(exc).__name__,
                message=str(exc),
            )

    async def apply_rule(rule: FaultRule | None) -> None:
        if rule is None:
            return
        if rule.action == FAULT_SLEEP:
            await asyncio.sleep(rule.delay_seconds)
        elif rule.action == FAULT_ERROR:
            raise ApplicationError(
                rule.message,
                type=rule.error_type,
                non_retryable=not rule.retryable,
            )

    @activity.defn(name="decide_next_action")
    async def fake_decide_next_action(input: DecideInput) -> DecisionResult:
        info = activity.info()
        record(
            "started",
            "decide_next_action",
            info,
            job_id=input.job_id,
            step_number=input.step_number,
            input_json=canonical_input(input),
        )
        rule = harness.plan.match(
            "decide_next_action", input.step_number, info.attempt
        )
        try:
            await apply_rule(rule)
            if input.approval_granted and input.pending_draft is not None:
                result = DecisionResult(
                    decision=Decision(
                        action=ACTION_COMPLETE, report=input.pending_draft
                    ),
                    ai_message=None,
                )
            else:
                script = harness.scripts.for_step(
                    input.job_id, input.step_number
                )
                result = script.to_decision_result()
        except BaseException as exc:
            note_failure(
                "decide_next_action", info, input.job_id, input.step_number, exc
            )
            raise
        record(
            "completed",
            "decide_next_action",
            info,
            job_id=input.job_id,
            step_number=input.step_number,
            action=result.decision.action,
            tool_name=result.decision.tool_name,
        )
        return result

    @activity.defn(name="execute_tool")
    async def fake_execute_tool(input: ToolInput) -> ToolResult:
        info = activity.info()
        record(
            "started",
            "execute_tool",
            info,
            job_id=input.job_id,
            step_number=input.step_number,
            input_json=canonical_input(input),
        )
        rule = harness.plan.match(
            "execute_tool", input.step_number, info.attempt
        )
        try:
            await apply_rule(rule)
            content = harness.tool_results.get(
                (input.job_id, input.step_number)
            )
            if content is None:
                content = (
                    f"deterministic tool result for {input.tool_name} "
                    f"at step {input.step_number}"
                )
        except BaseException as exc:
            note_failure(
                "execute_tool", info, input.job_id, input.step_number, exc
            )
            raise
        record(
            "completed",
            "execute_tool",
            info,
            job_id=input.job_id,
            step_number=input.step_number,
            tool_name=input.tool_name,
        )
        return ToolResult(tool_name=input.tool_name, content=content)

    @activity.defn(name="save_draft")
    async def fake_save_draft(input: DraftInput) -> DraftRef:
        info = activity.info()
        record(
            "started",
            "save_draft",
            info,
            job_id=input.job_id,
            step_number=input.step_number,
            draft_id=input.draft_id,
        )
        rule = harness.plan.match("save_draft", input.step_number, info.attempt)
        try:
            await apply_rule(rule)
            result = await save_draft(input)
        except BaseException as exc:
            note_failure(
                "save_draft", info, input.job_id, input.step_number, exc
            )
            raise
        record(
            "completed",
            "save_draft",
            info,
            job_id=input.job_id,
            step_number=input.step_number,
            draft_id=result.draft_id,
            uri=result.uri,
        )
        return result

    @activity.defn(name="save_final_report")
    async def fake_save_final_report(input: ReportInput) -> ReportRef:
        info = activity.info()
        record(
            "started",
            "save_final_report",
            info,
            job_id=input.job_id,
            step_number=input.step_number,
        )
        rule = harness.plan.match(
            "save_final_report", input.step_number, info.attempt
        )
        try:
            await apply_rule(rule)
            result = await save_final_report(input)
        except BaseException as exc:
            note_failure(
                "save_final_report", info, input.job_id, input.step_number, exc
            )
            raise
        record(
            "completed",
            "save_final_report",
            info,
            job_id=input.job_id,
            step_number=input.step_number,
            uri=result.uri,
        )
        return result

    @activity.defn(name="publish_report")
    async def fake_publish_report(input: PublishInput) -> PublishResult:
        info = activity.info()
        step = input.step_number
        record(
            "started",
            "publish_report",
            info,
            job_id=input.job_id,
            step_number=step,
            input_json=canonical_input(input),
            idempotency_key=input.idempotency_key,
        )
        rule = harness.plan.match("publish_report", step, info.attempt)
        try:
            await apply_rule(rule)
            result = await publish_report(input)
            record(
                "committed",
                "publish_report",
                info,
                job_id=input.job_id,
                step_number=step,
                publication_id=result.publication_id,
                duplicate=result.duplicate,
                uri=result.uri,
                idempotency_key=result.idempotency_key,
            )
            if rule is not None and rule.action == FAULT_COMMIT_THEN_FAIL:
                raise ApplicationError(
                    rule.message,
                    type=rule.error_type,
                    non_retryable=not rule.retryable,
                )
        except BaseException as exc:
            note_failure("publish_report", info, input.job_id, step, exc)
            raise
        record(
            "completed",
            "publish_report",
            info,
            job_id=input.job_id,
            step_number=step,
            publication_id=result.publication_id,
            duplicate=result.duplicate,
            uri=result.uri,
            idempotency_key=result.idempotency_key,
        )
        return result

    return [
        fake_decide_next_action,
        fake_execute_tool,
        fake_save_draft,
        fake_save_final_report,
        fake_publish_report,
    ]


@dataclass(frozen=True)
class ActivityHistoryEvent:
    """One Activity history event resolved against its Scheduled event."""

    event: str
    event_id: int
    event_time: datetime | None
    activity_type: str
    activity_id: str
    attempt: int | None = None
    identity: str | None = None
    timeout_type: str | None = None
    failure_type: str | None = None
    failure_message: str | None = None
    last_failure_type: str | None = None
    last_failure_message: str | None = None
    last_failure_timeout_type: str | None = None
    retry_state: str | None = None


def _event_time(event: Any) -> datetime | None:
    moment = getattr(event, "event_time", None)
    if moment is None or not moment.ByteSize():
        return None
    return moment.ToDatetime(tzinfo=UTC)


def _failure_type(failure: Any) -> str | None:
    if failure is not None and failure.HasField("application_failure_info"):
        value = failure.application_failure_info.type
        return value or None
    return None


def summarize_activity_history(
    events: Iterable[Any],
) -> list[ActivityHistoryEvent]:
    """Extract Activity schedule/start/complete/fail/timeout events.

    Activity Started/Completed/Failed/TimedOut events only carry the id of
    their Scheduled event, so this resolves the Activity type and Activity id
    for each one.
    """
    from temporalio.api.enums.v1 import EventType, RetryState, TimeoutType

    scheduled: dict[int, tuple[str, str]] = {}
    summary: list[ActivityHistoryEvent] = []
    for event in events:
        name = EventType.Name(event.event_type).removeprefix("EVENT_TYPE_")
        if name == "ACTIVITY_TASK_SCHEDULED":
            attrs = event.activity_task_scheduled_event_attributes
            scheduled[event.event_id] = (
                attrs.activity_type.name,
                attrs.activity_id,
            )
            summary.append(
                ActivityHistoryEvent(
                    event="scheduled",
                    event_id=event.event_id,
                    event_time=_event_time(event),
                    activity_type=attrs.activity_type.name,
                    activity_id=attrs.activity_id,
                    attempt=1,
                )
            )
            continue
        if name == "ACTIVITY_TASK_STARTED":
            attrs = event.activity_task_started_event_attributes
            activity_type, activity_id = scheduled.get(
                attrs.scheduled_event_id, ("", "")
            )
            # Newer servers do not write an ActivityTaskFailed event for each
            # retried attempt; the previous attempt's failure is carried on
            # the next ActivityTaskStarted.last_failure instead.
            previous = (
                attrs.last_failure
                if attrs.HasField("last_failure")
                else None
            )
            summary.append(
                ActivityHistoryEvent(
                    event="started",
                    event_id=event.event_id,
                    event_time=_event_time(event),
                    activity_type=activity_type,
                    activity_id=activity_id,
                    attempt=attrs.attempt,
                    identity=attrs.identity or None,
                    last_failure_type=_failure_type(previous),
                    last_failure_message=(
                        previous.message or None
                        if previous is not None
                        else None
                    ),
                    last_failure_timeout_type=(
                        TimeoutType.Name(
                            previous.timeout_failure_info.timeout_type
                        )
                        if previous is not None
                        and previous.HasField("timeout_failure_info")
                        else None
                    ),
                )
            )
            continue
        if name == "ACTIVITY_TASK_COMPLETED":
            attrs = event.activity_task_completed_event_attributes
            activity_type, activity_id = scheduled.get(
                attrs.scheduled_event_id, ("", "")
            )
            summary.append(
                ActivityHistoryEvent(
                    event="completed",
                    event_id=event.event_id,
                    event_time=_event_time(event),
                    activity_type=activity_type,
                    activity_id=activity_id,
                    identity=attrs.identity or None,
                )
            )
            continue
        if name == "ACTIVITY_TASK_FAILED":
            attrs = event.activity_task_failed_event_attributes
            activity_type, activity_id = scheduled.get(
                attrs.scheduled_event_id, ("", "")
            )
            summary.append(
                ActivityHistoryEvent(
                    event="failed",
                    event_id=event.event_id,
                    event_time=_event_time(event),
                    activity_type=activity_type,
                    activity_id=activity_id,
                    identity=attrs.identity or None,
                    failure_type=_failure_type(attrs.failure),
                    failure_message=attrs.failure.message or None,
                    retry_state=(
                        RetryState.Name(attrs.retry_state)
                        if attrs.retry_state
                        else None
                    ),
                )
            )
            continue
        if name == "ACTIVITY_TASK_TIMED_OUT":
            attrs = event.activity_task_timed_out_event_attributes
            activity_type, activity_id = scheduled.get(
                attrs.scheduled_event_id, ("", "")
            )
            timeout_type = None
            if attrs.failure.HasField("timeout_failure_info"):
                timeout_type = TimeoutType.Name(
                    attrs.failure.timeout_failure_info.timeout_type
                )
            summary.append(
                ActivityHistoryEvent(
                    event="timed_out",
                    event_id=event.event_id,
                    event_time=_event_time(event),
                    activity_type=activity_type,
                    activity_id=activity_id,
                    timeout_type=timeout_type,
                    failure_type=_failure_type(attrs.failure),
                    failure_message=attrs.failure.message or None,
                    retry_state=(
                        RetryState.Name(attrs.retry_state)
                        if attrs.retry_state
                        else None
                    ),
                )
            )
            continue
        if name == "ACTIVITY_TASK_CANCELED":
            attrs = event.activity_task_canceled_event_attributes
            activity_type, activity_id = scheduled.get(
                attrs.scheduled_event_id, ("", "")
            )
            summary.append(
                ActivityHistoryEvent(
                    event="canceled",
                    event_id=event.event_id,
                    event_time=_event_time(event),
                    activity_type=activity_type,
                    activity_id=activity_id,
                )
            )
    return summary


def select_history_events(
    entries: Iterable[ActivityHistoryEvent],
    *,
    activity_type: str | None = None,
    activity_id: str | None = None,
    event: str | None = None,
) -> list[ActivityHistoryEvent]:
    """Filter summarized Activity history events."""
    selected: list[ActivityHistoryEvent] = []
    for entry in entries:
        if activity_type is not None and entry.activity_type != activity_type:
            continue
        if activity_id is not None and entry.activity_id != activity_id:
            continue
        if event is not None and entry.event != event:
            continue
        selected.append(entry)
    return selected


async def fetch_history_events(handle: Any) -> list[Any]:
    """Fetch the complete Workflow event history for a handle."""
    return [event async for event in handle.fetch_history_events()]


def history_event_names(events: Iterable[Any]) -> list[str]:
    """Return the Temporal history event type names in history order."""
    from temporalio.api.enums.v1 import EventType

    return [
        EventType.Name(event.event_type).removeprefix("EVENT_TYPE_")
        for event in events
    ]


def env_address(env: Any) -> str:
    """Return the frontend ``host:port`` of a WorkflowEnvironment's server."""
    target = getattr(getattr(env, "_server", None), "target", None)
    if target:
        return str(target)
    return str(env.client.service_client.config.target_host)


def uri_to_path(uri: str) -> Path:
    """Convert a ``file://`` URI returned by storage to a local Path."""
    return Path(url2pathname(urlparse(uri).path))


def make_job(
    *,
    job_id: str | None = None,
    tenant_id: str = "tenant-test",
    question: str = "Who is the individual?",
    deadline_seconds: float = 120.0,
    require_approval: bool = False,
    max_steps: int = 16,
    document_ids: list[str] | None = None,
) -> JobInput:
    """Build a ``JobInput`` for a test with a fresh job id and deadline."""
    now = datetime.now(UTC)
    resolved_id = job_id or f"job-{uuid.uuid4().hex[:12]}"
    return JobInput(
        job_id=resolved_id,
        tenant_id=tenant_id,
        created_at=now,
        deadline_at=now + timedelta(seconds=deadline_seconds),
        priority=0,
        idempotency_key=f"{tenant_id}:{resolved_id}",
        document_ids=list(document_ids or []),
        question=question,
        require_approval=require_approval,
        max_steps=max_steps,
    )


def write_harness_config(path: Path, harness: Harness) -> Path:
    """Write a harness config JSON file for ``worker_process.py``."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(harness.config_dict(), sort_keys=True), encoding="utf-8"
    )
    return path


def spawn_worker_process(
    *,
    address: str,
    task_queue: str,
    storage_root: Path,
    config_path: Path,
    label: str,
    ready_file: Path | None = None,
    role: str = "both",
    log_file: Path | None = None,
) -> subprocess.Popen:
    """Launch ``tests/temporal/worker_process.py`` as a separate process.

    The caller owns the returned process and should hard-kill it (``kill``)
    to simulate real Worker loss. ``ready_file`` is written by the Worker
    with its pid/label just before it starts polling. ``role`` selects the
    task-queue role: ``both`` (default), ``workflow`` only or ``activity``
    only.
    """
    command = [
        sys.executable,
        str(Path(__file__).resolve().with_name("worker_process.py")),
        "--address",
        address,
        "--task-queue",
        task_queue,
        "--storage-root",
        str(storage_root),
        "--config",
        str(config_path),
        "--label",
        label,
        "--role",
        role,
    ]
    if ready_file is not None:
        command += ["--ready-file", str(ready_file)]
    if log_file is not None:
        command += ["--log-file", str(log_file)]
    return subprocess.Popen(command)


# ---------------------------------------------------------------------------
# Part 2: event, attempt, step and cancellation counters with timestamps
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class EventRecord:
    """One external event submission observed by the test harness.

    ``submitted_at``/``completed_at`` are wall-clock timestamps taken around
    the ``submit_event`` Workflow update, so a test can assert event latency
    and ordering. ``accepted``/``reason``/``status`` are the ``EventAck``
    fields; ``error`` is set when the update itself failed (for example
    because the execution is already closed).
    """

    event_id: str
    job_id: str
    event_type: str
    approval_id: str
    decision: str
    submitted_at: float
    completed_at: float
    accepted: bool | None = None
    reason: str | None = None
    status: str | None = None
    error: str | None = None

    @property
    def duplicate(self) -> bool:
        """True when the Workflow rejected the event as a duplicate."""
        return self.reason == "duplicate_event"

    @property
    def late(self) -> bool:
        """True when the event arrived after the job was already terminal.

        A late event is either rejected by the Workflow with ``job_terminal``
        or rejected by the Temporal server because the execution is closed.
        """
        return self.reason == "job_terminal" or self.error is not None

    @property
    def rejected(self) -> bool:
        return self.accepted is False or self.error is not None

    def to_json(self) -> str:
        return json.dumps(dataclasses.asdict(self), sort_keys=True, default=str)


class EventLedger:
    """Event counters and timestamps for one test.

    Records every external event submission so a test can count accepted,
    duplicate and late events and assert that a rejected event changed
    nothing.
    """

    def __init__(self) -> None:
        self.events: list[EventRecord] = []
        self._lock = threading.Lock()

    def add(self, record: EventRecord) -> EventRecord:
        with self._lock:
            self.events.append(record)
        return record

    @property
    def accepted(self) -> list[EventRecord]:
        return [record for record in self.events if record.accepted is True]

    @property
    def duplicates(self) -> list[EventRecord]:
        return [record for record in self.events if record.duplicate]

    @property
    def late(self) -> list[EventRecord]:
        return [record for record in self.events if record.late]

    def reasons(self) -> dict[str, int]:
        """Count submissions per machine-readable reason (or ``error``)."""
        counts: dict[str, int] = {}
        for record in self.events:
            key = record.reason or "error"
            counts[key] = counts.get(key, 0) + 1
        return counts

    def count(self, reason: str) -> int:
        return self.reasons().get(reason, 0)


async def submit_event(
    handle: Any,
    event: ApprovalEvent,
    *,
    ledger: EventLedger | None = None,
) -> EventRecord:
    """Send one external event through the ``submit_event`` update.

    The returned :class:`EventRecord` carries the ``EventAck`` or the update
    error, so a test can assert both accepted and rejected deliveries without
    the helper raising. When ``ledger`` is supplied the record is also added
    to it.
    """
    submitted_at = time.time()
    ack: EventAck | None = None
    error: str | None = None
    try:
        ack = await handle.execute_update(AgentJobWorkflow.submit_event, event)
    except Exception as exc:  # noqa: BLE001 - recorded, asserted by the test
        error = f"{type(exc).__name__}: {exc}"
    completed_at = time.time()
    record = EventRecord(
        event_id=event.event_id,
        job_id=event.job_id,
        event_type=event.event_type,
        approval_id=event.approval_id,
        decision=event.decision,
        submitted_at=submitted_at,
        completed_at=completed_at,
        accepted=ack.accepted if ack is not None else None,
        reason=ack.reason if ack is not None else None,
        status=ack.status if ack is not None else None,
        error=error,
    )
    if ledger is not None:
        ledger.add(record)
    return record



@dataclass
class CancellationProbe:
    """Timing of one cancellation request and the observed stop of work.

    ``requested_at`` is taken immediately before ``WorkflowHandle.cancel``;
    ``closed_at`` when the test observes the execution closed; ``stopped_at``
    the timestamp of the last harness Activity record at or after the request
    (the point at which processing stopped). All timestamps use the same wall
    clock as :attr:`ActivityRecord.timestamp`.
    """

    reason: str
    requested_at: float = 0.0
    closed_at: float | None = None
    stopped_at: float | None = None

    async def request(self, handle: Any) -> None:
        self.requested_at = time.time()
        await handle.cancel(reason=self.reason)

    def observe_closed(self) -> None:
        self.closed_at = time.time()

    def observe_stop(self, records: Iterable[ActivityRecord]) -> None:
        after = [
            record.timestamp
            for record in records
            if record.timestamp >= self.requested_at
        ]
        self.stopped_at = max(after) if after else self.requested_at

    @property
    def stop_seconds(self) -> float | None:
        """Seconds from the cancel request until processing stopped."""
        if self.stopped_at is None:
            return None
        return self.stopped_at - self.requested_at

    @property
    def close_seconds(self) -> float | None:
        """Seconds from the cancel request until the execution was closed."""
        if self.closed_at is None:
            return None
        return self.closed_at - self.requested_at


def records_after(
    records: Iterable[ActivityRecord], timestamp: float
) -> list[ActivityRecord]:
    """Return the harness records written at or after ``timestamp``."""
    return [record for record in records if record.timestamp >= timestamp]


def activity_counts(
    records: Iterable[ActivityRecord], *, event: str = "started"
) -> dict[str, int]:
    """Count recorded Activity events per Activity type."""
    counts: dict[str, int] = {}
    for record in records:
        if record.event != event:
            continue
        counts[record.activity] = counts.get(record.activity, 0) + 1
    return counts


def step_counts(
    records: Iterable[ActivityRecord], *, event: str = "started"
) -> dict[int, int]:
    """Count recorded Activity events per logical step number."""
    counts: dict[int, int] = {}
    for record in records:
        if record.event != event or record.step_number is None:
            continue
        counts[record.step_number] = counts.get(record.step_number, 0) + 1
    return counts


def publication_rows(db_path: Path) -> list[dict[str, str]]:
    """Read the rows of the isolated SQLite publication sink.

    Returns an empty list when the database does not exist yet, so a test can
    assert "no publication was created" without creating the file.
    """
    path = Path(db_path)
    if not path.is_file():
        return []
    conn = sqlite3.connect(path, timeout=30)
    try:
        try:
            rows = conn.execute(
                "SELECT idempotency_key, publication_id, job_id, tenant_id, "
                "report_uri, created_at FROM publications ORDER BY created_at"
            ).fetchall()
        except sqlite3.OperationalError:
            return []
    finally:
        conn.close()
    return [
        {
            "idempotency_key": row[0],
            "publication_id": row[1],
            "job_id": row[2],
            "tenant_id": row[3],
            "report_uri": row[4],
            "created_at": row[5],
        }
        for row in rows
    ]

