"""Recovery and idempotency tests for the Temporal agent-job workflow.

Workflow tests run against the existing Temporal dev server (``TEMPORAL_ADDRESS``
or ``localhost:7233``) with a real simulator worker subprocess per scenario.
The simulator Activities are deterministic and never call a real LLM or
OpenViking; only ``publish_report`` touches the real local SQLite publication
store.
"""

from __future__ import annotations

import dataclasses
import json
import os
from pathlib import Path
from typing import Any

import pytest
from temporalio.client import Client
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from openviking_agent.temporal.models import (
    ACTION_CALL_TOOL,
    ACTION_COMPLETE,
    ACTION_REQUEST_APPROVAL,
    STATUS_FAILED,
    STATUS_SUCCEEDED,
    DecideInput,
    PublishInput,
    ToolInput,
)
from openviking_agent.temporal.sim_harness import (
    Scenario,
    count_publication_rows,
    make_job,
    read_sim_log,
    run_scenario,
    validate_between_steps_history,
    validate_next_activity_gated_history,
)
from openviking_agent.temporal.simulators import (
    sim_decide_next_action,
    sim_execute_tool,
    sim_publish_report,
)


@pytest.fixture
def temporal_address() -> str:
    return os.getenv("TEMPORAL_ADDRESS", "localhost:7233")


def _tool_then_complete_config() -> dict[str, Any]:
    return {
        "decisions": [
            {
                "step": 0,
                "action": ACTION_CALL_TOOL,
                "tool_name": "keyword_search",
                "arguments": {"query": "ozempic"},
                "tool_call_id": "call-1",
            },
            {"step": 1, "action": ACTION_COMPLETE, "report": "The answer."},
        ],
        "tool_results": [
            {
                "step": 0,
                "tool_name": "keyword_search",
                "content": "result for keyword_search",
            }
        ],
    }


def _complete_only_config() -> dict[str, Any]:
    return {
        "decisions": [{"step": 0, "action": ACTION_COMPLETE, "report": "The answer."}]
    }


def _entries(
    result: dict[str, Any],
    *,
    activity: str | None = None,
    step: int | None = None,
    outcome: str | None = None,
) -> list[dict[str, Any]]:
    entries = result.get("simulator_log") or []
    if activity is not None:
        entries = [e for e in entries if e.get("activity") == activity]
    if step is not None:
        entries = [e for e in entries if e.get("step") == step]
    if outcome is not None:
        entries = [e for e in entries if e.get("outcome") == outcome]
    return entries


def _started_attempts(
    result: dict[str, Any], activity: str, step: int | None
) -> list[int]:
    return [
        int(entry.get("attempt", 1))
        for entry in _entries(result, activity=activity, step=step, outcome="started")
    ]


def _write_config(path: Path, config: dict[str, Any]) -> None:
    path.write_text(json.dumps(config), encoding="utf-8")


# ---------------------------------------------------------------------------
# Simulator unit tests (no Temporal server)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_simulator_scripted_decisions_and_log_fields(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    config_path = tmp_path / "sim_config.json"
    log_path = tmp_path / "sim_log.jsonl"
    _write_config(
        config_path,
        {
            "decisions": [
                {
                    "step": 0,
                    "action": ACTION_REQUEST_APPROVAL,
                    "draft_id": "job-1:draft:0",
                    "report": "Draft report",
                },
                {"step": 1, "action": ACTION_COMPLETE, "report": "Final"},
            ]
        },
    )
    monkeypatch.setenv("SIM_CONFIG", str(config_path))
    monkeypatch.setenv("SIM_LOG", str(log_path))
    env = ActivityEnvironment()

    approval = await env.run(
        sim_decide_next_action,
        DecideInput(
            job_id="job-1",
            tenant_id="tenant-test",
            question="q",
            document_ids=[],
            messages=[],
            step_number=0,
            max_steps=16,
            require_approval=True,
            approval_granted=False,
        ),
    )
    assert approval.decision.action == ACTION_REQUEST_APPROVAL
    assert approval.decision.draft_id == "job-1:draft:0"
    assert approval.decision.report == "Draft report"

    complete = await env.run(
        sim_decide_next_action,
        DecideInput(
            job_id="job-1",
            tenant_id="tenant-test",
            question="q",
            document_ids=[],
            messages=[],
            step_number=1,
            max_steps=16,
            require_approval=False,
            approval_granted=False,
        ),
    )
    assert complete.decision.action == ACTION_COMPLETE
    assert complete.decision.report == "Final"

    entries = read_sim_log(log_path)
    assert entries
    for entry in entries:
        assert entry["timestamp"]
        assert entry["activity"] == "decide_next_action"
        assert entry["attempt"] == 1
        assert entry["job_id"] == "job-1"
        assert entry["outcome"] in {"started", "succeeded"}
    assert [e["step"] for e in entries if e["outcome"] == "started"] == [0, 1]


@pytest.mark.asyncio
async def test_simulator_transient_and_permanent_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    config_path = tmp_path / "sim_config.json"
    log_path = tmp_path / "sim_log.jsonl"
    monkeypatch.setenv("SIM_CONFIG", str(config_path))
    monkeypatch.setenv("SIM_LOG", str(log_path))
    env = ActivityEnvironment()
    payload = ToolInput(
        job_id="job-1",
        tenant_id="tenant-test",
        document_ids=[],
        step_number=0,
        tool_name="keyword_search",
        arguments={"query": "x"},
    )

    _write_config(
        config_path,
        {
            "errors": [
                {
                    "activity": "execute_tool",
                    "step": 0,
                    "attempts": [1],
                    "kind": "transient",
                    "type": "TransientError",
                    "message": "transient boom",
                }
            ]
        },
    )
    with pytest.raises(ApplicationError) as transient:
        await env.run(sim_execute_tool, payload)
    assert transient.value.non_retryable is False
    assert transient.value.type == "TransientError"

    _write_config(
        config_path,
        {
            "errors": [
                {
                    "activity": "execute_tool",
                    "step": 0,
                    "attempts": [1],
                    "kind": "permanent",
                    "type": "InvalidInput",
                    "message": "permanent boom",
                }
            ]
        },
    )
    with pytest.raises(ApplicationError) as permanent:
        await env.run(sim_execute_tool, payload)
    assert permanent.value.non_retryable is True
    assert permanent.value.type == "InvalidInput"


@pytest.mark.asyncio
async def test_simulator_publish_wrapper_lost_ack_is_idempotent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    reports_dir = tmp_path / "reports"
    monkeypatch.setenv("REPORTS_DIR", str(reports_dir))
    monkeypatch.setenv("PUBLICATIONS_DB", str(reports_dir / "publications.db"))
    monkeypatch.setenv("PUBLICATIONS_DIR", str(reports_dir / "publications"))
    config_path = tmp_path / "sim_config.json"
    log_path = tmp_path / "sim_log.jsonl"
    _write_config(
        config_path,
        {"publish": {"lost_ack": "error", "lost_ack_attempts": [1]}},
    )
    monkeypatch.setenv("SIM_CONFIG", str(config_path))
    monkeypatch.setenv("SIM_LOG", str(log_path))
    env = ActivityEnvironment()
    payload = PublishInput(
        job_id="job-1",
        tenant_id="tenant-test",
        report_uri="file:///tmp/final.md",
        idempotency_key="job-1:publish:final",
    )

    env.info = dataclasses.replace(env.info, attempt=1)
    with pytest.raises(ApplicationError) as lost:
        await env.run(sim_publish_report, payload)
    assert lost.value.non_retryable is False
    assert lost.value.type == "LostAck"

    env.info = dataclasses.replace(env.info, attempt=2)
    result = await env.run(sim_publish_report, payload)
    assert result.duplicate is True
    total, key_count = count_publication_rows(
        reports_dir / "publications.db", "job-1:publish:final"
    )
    assert total == 1
    assert key_count == 1
    entries = read_sim_log(log_path)
    assert [e["outcome"] for e in entries if e["activity"] == "publish_report"] == [
        "started",
        "published",
        "lost_ack",
        "started",
        "published",
        "succeeded",
    ]


# ---------------------------------------------------------------------------
# Workflow recovery tests (real Temporal server + simulator worker subprocess)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_between_steps_kill_strict_boundary(
    temporal_address: str, tmp_path: Path
):
    client = await Client.connect(temporal_address)
    config = _tool_then_complete_config()
    config["workflow_task_pause"] = {
        "on": "tool_result",
        "tool_name": "keyword_search",
        "index": 1,
        "timeout_seconds": 30.0,
    }
    scenario = Scenario(
        name="between_steps_kill",
        config=config,
        job=make_job(),
        kill_trigger_file_name="workflow_task_pause.json",
        restart=True,
        timeout_seconds=60.0,
        task_timeout_seconds=2.0,
        capture_history_at_kill=True,
        history_validator=validate_between_steps_history,
        kill_point=(
            "after execute_tool step 0 ActivityTaskCompleted; before "
            "decide_next_action step 1 ActivityTaskScheduled/Started"
        ),
        kill_landed_during=(
            "workflow task activation for execute_tool step 0 result "
            "(paused before workflow code runs)"
        ),
        metadata={"strict_between_steps": True},
    )
    result = await run_scenario(
        client,
        scenario,
        address=temporal_address,
        work_root=tmp_path / scenario.name,
    )

    assert result["status"] == STATUS_SUCCEEDED
    assert result["steps_completed"] == 2
    assert result["report"] == "The answer."

    history = result["history_at_kill"]
    assert history is not None
    tool_completed = [
        entry
        for entry in history
        if entry["type"] == "ActivityTaskCompleted"
        and entry.get("activity") == "execute_tool"
    ]
    assert tool_completed
    tool_completed_id = int(tool_completed[-1]["event_id"])
    assert not [
        entry
        for entry in history
        if entry["type"] == "ActivityTaskScheduled"
        and entry.get("activity") == "decide_next_action"
        and int(entry["event_id"]) > tool_completed_id
    ]
    assert not [
        entry
        for entry in history
        if entry["type"] == "ActivityTaskStarted"
        and entry.get("activity") == "decide_next_action"
        and int(entry["event_id"]) > tool_completed_id
    ]
    assert not [
        entry
        for entry in history
        if entry["type"] == "WorkflowTaskCompleted"
        and int(entry["event_id"]) > tool_completed_id
    ]

    assert _started_attempts(result, "execute_tool", 0) == [1]
    assert (
        len(
            _entries(
                result,
                activity="execute_tool",
                step=0,
                outcome="succeeded",
            )
        )
        == 1
    )
    assert _started_attempts(result, "decide_next_action", 1) == [1]
    measurements = result["measurements"]
    assert measurements["repeated_tool_calls"] == 0
    assert measurements["repeated_llm_calls"] == 0
    assert measurements["kill_to_restart_seconds"] is not None
    assert measurements["restart_to_resumed_seconds"] is not None
    assert measurements["restart_to_completion_seconds"] is not None
    assert len(result["worker_pids"]) == 2
    assert result["trigger_source"] == "file"
    assert result["trigger_entry"]["outcome"] == "paused"
    assert result["trigger_entry"]["tool_name"] == "keyword_search"
    assert result["metadata"]["strict_between_steps"] is True


@pytest.mark.asyncio
async def test_next_activity_gated_kill_is_distinct(
    temporal_address: str, tmp_path: Path
):
    client = await Client.connect(temporal_address)
    config = _tool_then_complete_config()
    config["gates"] = [
        {
            "activity": "decide_next_action",
            "step": 1,
            "attempt": 1,
            "timeout_seconds": 30.0,
        }
    ]
    scenario = Scenario(
        name="next_activity_gated_kill",
        config=config,
        job=make_job(),
        kill_trigger=lambda entry: (
            entry.get("activity") == "decide_next_action"
            and entry.get("step") == 1
            and entry.get("attempt") == 1
            and entry.get("outcome") == "gated"
        ),
        restart=True,
        timeout_seconds=60.0,
        capture_history_at_kill=True,
        history_validator=validate_next_activity_gated_history,
        kill_point=(
            "after execute_tool step 0 completed; decide_next_action step 1 "
            "Activity started and held at simulator gate"
        ),
        kill_landed_during="decide_next_action step 1 attempt 1 (gated)",
        metadata={"strict_between_steps": False, "gate_based": True},
    )
    result = await run_scenario(
        client,
        scenario,
        address=temporal_address,
        work_root=tmp_path / scenario.name,
    )

    assert result["status"] == STATUS_SUCCEEDED
    history = result["history_at_kill"]
    assert history is not None
    tool_completed = [
        entry
        for entry in history
        if entry["type"] == "ActivityTaskCompleted"
        and entry.get("activity") == "execute_tool"
    ]
    assert tool_completed
    tool_completed_id = int(tool_completed[-1]["event_id"])
    assert [
        entry
        for entry in history
        if entry["type"] == "ActivityTaskScheduled"
        and entry.get("activity") == "decide_next_action"
        and int(entry["event_id"]) > tool_completed_id
    ]

    assert _started_attempts(result, "execute_tool", 0) == [1]
    assert _started_attempts(result, "decide_next_action", 1) == [1, 2]
    gated = _entries(result, activity="decide_next_action", step=1, outcome="gated")
    assert len(gated) == 1
    assert gated[0]["attempt"] == 1
    succeeded = _entries(
        result, activity="decide_next_action", step=1, outcome="succeeded"
    )
    assert any(entry["attempt"] == 2 for entry in succeeded)
    measurements = result["measurements"]
    assert measurements["repeated_tool_calls"] == 0
    assert measurements["repeated_llm_calls"] == 1
    assert result["trigger_source"] == "log"
    assert result["trigger_entry"]["outcome"] == "gated"
    assert result["metadata"]["strict_between_steps"] is False
    assert result["metadata"]["gate_based"] is True


@pytest.mark.asyncio
async def test_killed_tool_activity_retried_attempt_2(
    temporal_address: str, tmp_path: Path
):
    client = await Client.connect(temporal_address)
    config = _tool_then_complete_config()
    config["delays"] = [
        {
            "activity": "execute_tool",
            "step": 0,
            "attempt": 1,
            "seconds": 30.0,
        }
    ]
    scenario = Scenario(
        name="tool_kill",
        config=config,
        job=make_job(),
        kill_trigger=lambda entry: (
            entry.get("activity") == "execute_tool"
            and entry.get("step") == 0
            and entry.get("attempt") == 1
            and entry.get("outcome") == "started"
        ),
        restart=True,
        timeout_seconds=60.0,
        kill_point="during execute_tool step 0 attempt 1",
        kill_landed_during="execute_tool step 0 attempt 1",
    )
    result = await run_scenario(
        client,
        scenario,
        address=temporal_address,
        work_root=tmp_path / scenario.name,
    )

    assert result["status"] == STATUS_SUCCEEDED
    assert _started_attempts(result, "execute_tool", 0) == [1, 2]
    succeeded = _entries(result, activity="execute_tool", step=0, outcome="succeeded")
    assert any(entry["attempt"] == 2 for entry in succeeded)
    measurements = result["measurements"]
    assert measurements["repeated_tool_calls"] == 1
    assert measurements["repeated_llm_calls"] == 0
    assert len(result["worker_pids"]) == 2


@pytest.mark.asyncio
async def test_killed_llm_activity_retried_attempt_2(
    temporal_address: str, tmp_path: Path
):
    client = await Client.connect(temporal_address)
    config = _tool_then_complete_config()
    config["delays"] = [
        {
            "activity": "decide_next_action",
            "step": 0,
            "attempt": 1,
            "seconds": 30.0,
        }
    ]
    scenario = Scenario(
        name="llm_kill",
        config=config,
        job=make_job(),
        kill_trigger=lambda entry: (
            entry.get("activity") == "decide_next_action"
            and entry.get("step") == 0
            and entry.get("attempt") == 1
            and entry.get("outcome") == "started"
        ),
        restart=True,
        timeout_seconds=60.0,
        kill_point="during decide_next_action step 0 attempt 1",
        kill_landed_during="decide_next_action step 0 attempt 1",
    )
    result = await run_scenario(
        client,
        scenario,
        address=temporal_address,
        work_root=tmp_path / scenario.name,
    )

    assert result["status"] == STATUS_SUCCEEDED
    assert _started_attempts(result, "decide_next_action", 0) == [1, 2]
    succeeded = _entries(
        result, activity="decide_next_action", step=0, outcome="succeeded"
    )
    assert any(entry["attempt"] == 2 for entry in succeeded)
    measurements = result["measurements"]
    assert measurements["repeated_llm_calls"] == 1
    assert measurements["repeated_tool_calls"] == 0
    assert len(result["worker_pids"]) == 2


@pytest.mark.asyncio
async def test_lost_publication_ack_is_idempotent(
    temporal_address: str, tmp_path: Path
):
    client = await Client.connect(temporal_address)
    config = _complete_only_config()
    config["publish"] = {"lost_ack": "error", "lost_ack_attempts": [1]}
    scenario = Scenario(
        name="lost_publish_ack",
        config=config,
        job=make_job(),
        timeout_seconds=60.0,
        kill_point="after publish_report real publish, before ack (error)",
    )
    result = await run_scenario(
        client,
        scenario,
        address=temporal_address,
        work_root=tmp_path / scenario.name,
    )

    assert result["status"] == STATUS_SUCCEEDED
    assert result["publication"]["duplicate"] is True
    assert result["sqlite_rows_total"] == 1
    assert result["sqlite_rows_for_key"] == 1
    assert _started_attempts(result, "publish_report", None) == [1, 2]
    lost = _entries(result, activity="publish_report", outcome="lost_ack")
    assert len(lost) == 1
    assert lost[0]["attempt"] == 1
    succeeded = _entries(result, activity="publish_report", outcome="succeeded")
    assert any(
        entry["attempt"] == 2 and entry.get("duplicate") is True for entry in succeeded
    )
    measurements = result["measurements"]
    assert measurements["repeated_publish_calls"] == 1
    assert measurements["duplicate_logical_publications"] == 0
    assert measurements["publication_duplicate_flag"] is True


@pytest.mark.asyncio
async def test_lost_publication_ack_after_worker_kill_is_idempotent(
    temporal_address: str, tmp_path: Path
):
    client = await Client.connect(temporal_address)
    config = _complete_only_config()
    config["publish"] = {
        "lost_ack": "block",
        "lost_ack_attempts": [1],
        "block_seconds": 30.0,
    }
    scenario = Scenario(
        name="lost_publish_ack_kill",
        config=config,
        job=make_job(),
        kill_trigger=lambda entry: (
            entry.get("activity") == "publish_report"
            and entry.get("attempt") == 1
            and entry.get("outcome") == "blocked"
        ),
        restart=True,
        timeout_seconds=60.0,
        kill_point="after publish_report real publish, before ack (blocked)",
        kill_landed_during="publish_report attempt 1 (blocked)",
    )
    result = await run_scenario(
        client,
        scenario,
        address=temporal_address,
        work_root=tmp_path / scenario.name,
    )

    assert result["status"] == STATUS_SUCCEEDED
    assert result["publication"]["duplicate"] is True
    assert result["sqlite_rows_total"] == 1
    assert result["sqlite_rows_for_key"] == 1
    assert _started_attempts(result, "publish_report", None) == [1, 2]
    succeeded = _entries(result, activity="publish_report", outcome="succeeded")
    assert any(
        entry["attempt"] == 2 and entry.get("duplicate") is True for entry in succeeded
    )
    measurements = result["measurements"]
    assert measurements["repeated_publish_calls"] == 1
    assert measurements["duplicate_logical_publications"] == 0
    assert len(result["worker_pids"]) == 2


@pytest.mark.asyncio
async def test_bounded_transient_retries_exhaust_and_fail(
    temporal_address: str, tmp_path: Path
):
    client = await Client.connect(temporal_address)
    config = _tool_then_complete_config()
    config["errors"] = [
        {
            "activity": "execute_tool",
            "step": 0,
            "attempts": [1, 2, 3],
            "kind": "transient",
            "type": "TransientError",
            "message": "transient tool failure",
        }
    ]
    scenario = Scenario(
        name="transient_retries",
        config=config,
        job=make_job(),
        timeout_seconds=60.0,
        kill_point=None,
    )
    result = await run_scenario(
        client,
        scenario,
        address=temporal_address,
        work_root=tmp_path / scenario.name,
    )

    assert result["status"] == STATUS_FAILED
    assert result["error"] is not None
    assert result["error"].startswith("activity_failed:")
    assert "transient tool failure" in result["error"]
    assert _started_attempts(result, "execute_tool", 0) == [1, 2, 3]
    failed = _entries(result, activity="execute_tool", step=0, outcome="failed")
    assert len(failed) == 3
    started = _entries(result, activity="execute_tool", step=0, outcome="started")
    assert len(started) == 3
    first_delay = float(started[1]["monotonic"]) - float(started[0]["monotonic"])
    second_delay = float(started[2]["monotonic"]) - float(started[1]["monotonic"])
    assert 0.7 <= first_delay <= 2.5
    assert 1.5 <= second_delay <= 4.0
    measurements = result["measurements"]
    assert measurements["repeated_tool_calls"] == 2
    assert measurements["repeated_llm_calls"] == 0


@pytest.mark.asyncio
async def test_permanent_error_fails_after_one_attempt(
    temporal_address: str, tmp_path: Path
):
    client = await Client.connect(temporal_address)
    config = _tool_then_complete_config()
    config["errors"] = [
        {
            "activity": "execute_tool",
            "step": 0,
            "attempts": [1],
            "kind": "permanent",
            "type": "InvalidInput",
            "message": "permanent tool failure",
        }
    ]
    scenario = Scenario(
        name="permanent_error",
        config=config,
        job=make_job(),
        timeout_seconds=60.0,
        kill_point=None,
    )
    result = await run_scenario(
        client,
        scenario,
        address=temporal_address,
        work_root=tmp_path / scenario.name,
    )

    assert result["status"] == STATUS_FAILED
    assert result["error"] is not None
    assert result["error"].startswith("activity_failed:")
    assert "permanent tool failure" in result["error"]
    assert _started_attempts(result, "execute_tool", 0) == [1]
    failed = _entries(result, activity="execute_tool", step=0, outcome="failed")
    assert len(failed) == 1
    measurements = result["measurements"]
    assert measurements["repeated_tool_calls"] == 0
    assert measurements["repeated_llm_calls"] == 0
