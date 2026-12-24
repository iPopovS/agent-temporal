"""Unit tests for the deterministic, test-only fault-injection harness."""

from __future__ import annotations

import inspect
from pathlib import Path

import fault_harness
import pytest
from temporalio.exceptions import ApplicationError

from openviking_agent.temporal import activities as activities_module
from openviking_agent.temporal.activities import ALL_ACTIVITIES
from openviking_agent.temporal.workflows import activity_type_name


def test_empty_fault_plan_injects_nothing():
    plan = fault_harness.FaultPlan()
    for activity in (
        "decide_next_action",
        "execute_tool",
        "save_draft",
        "save_final_report",
        "publish_report",
    ):
        assert plan.match(activity, 0, 1) is None
        assert plan.match(activity, 3, 2) is None


def test_fault_rule_matches_by_activity_step_and_attempt():
    transient_for_two = fault_harness.FaultRule(
        activity="execute_tool",
        action=fault_harness.FAULT_ERROR,
        step_number=0,
        fail_attempts=2,
        message="transient tool failure",
    )
    slow_first = fault_harness.FaultRule(
        activity="execute_tool",
        action=fault_harness.FAULT_SLEEP,
        step_number=1,
        attempt=1,
        delay_seconds=30.0,
    )
    plan = fault_harness.FaultPlan((transient_for_two, slow_first))

    assert plan.match("execute_tool", 0, 1) is transient_for_two
    assert plan.match("execute_tool", 0, 2) is transient_for_two
    assert plan.match("execute_tool", 0, 3) is None
    assert plan.match("execute_tool", 1, 1) is slow_first
    assert plan.match("execute_tool", 1, 2) is None
    assert plan.match("decide_next_action", 0, 1) is None


def test_fault_rule_validation_rejects_ambiguous_or_invalid_rules():
    with pytest.raises(ValueError):
        fault_harness.FaultRule(activity="execute_tool", action="unknown")
    with pytest.raises(ValueError):
        fault_harness.FaultRule(
            activity="execute_tool",
            action=fault_harness.FAULT_ERROR,
            attempt=1,
            fail_attempts=1,
        )
    with pytest.raises(ValueError):
        fault_harness.FaultRule(
            activity="execute_tool", action=fault_harness.FAULT_SLEEP
        )


def test_unscripted_decision_is_a_permanent_invalid_input_error():
    scripts = fault_harness.DecisionScripts()
    with pytest.raises(ApplicationError) as exc_info:
        scripts.for_step("job-1", 0)
    assert exc_info.value.type == "InvalidInput"
    assert exc_info.value.non_retryable is True


def test_scripts_are_keyed_by_step_not_consumed():
    tool = fault_harness.DecisionScript(
        job_id="job-1",
        step_number=0,
        action=fault_harness.SCRIPT_TOOL,
        tool_name="keyword_search",
        arguments={"query": "ozempic"},
    )
    scripts = fault_harness.DecisionScripts([tool])
    first = scripts.for_step("job-1", 0).to_decision_result()
    second = scripts.for_step("job-1", 0).to_decision_result()
    assert first.decision == second.decision
    assert first.decision.tool_name == "keyword_search"
    assert first.ai_message is not None
    assert first.ai_message.role == "ai"


def test_recorder_writes_jsonl_and_helpers_count_attempts(tmp_path: Path):
    log = tmp_path / "events.jsonl"
    recorder = fault_harness.EventRecorder(path=log)
    recorder.record(
        "started",
        activity="execute_tool",
        job_id="job-1",
        step_number=0,
        attempt=1,
        input_json="{}",
    )
    recorder.record(
        "completed",
        activity="execute_tool",
        job_id="job-1",
        step_number=0,
        attempt=1,
    )
    recorder.record(
        "started",
        activity="decide_next_action",
        job_id="job-1",
        step_number=1,
        attempt=1,
    )

    loaded = fault_harness.read_events(log)
    assert len(loaded) == 3
    assert fault_harness.attempt_numbers(loaded, activity="execute_tool") == [1]
    completed = fault_harness.filter_records(
        loaded,
        event="completed",
        activity="execute_tool",
        step_number=0,
    )
    assert len(completed) == 1
    assert fault_harness.filter_records(loaded, job_id="other") == []


def test_harness_config_round_trips_through_json(tmp_path: Path):
    log = tmp_path / "events.jsonl"
    harness = fault_harness.Harness(
        scripts=fault_harness.DecisionScripts(
            [
                fault_harness.DecisionScript(
                    job_id="job-1",
                    step_number=0,
                    action=fault_harness.SCRIPT_TOOL,
                    tool_name="read_file",
                    arguments={"uri": "viking://doc/1"},
                ),
                fault_harness.DecisionScript(
                    job_id="job-1",
                    step_number=1,
                    action=fault_harness.SCRIPT_COMPLETE,
                    report="The answer.",
                ),
            ]
        ),
        plan=fault_harness.FaultPlan(
            (
                fault_harness.FaultRule(
                    activity="execute_tool",
                    action=fault_harness.FAULT_ERROR,
                    attempt=1,
                    message="first attempt fails",
                ),
            )
        ),
        recorder=fault_harness.EventRecorder(path=log),
        tool_results={("job-1", 0): "tool output"},
        label="worker-2",
    )

    restored = fault_harness.Harness.from_config(harness.config_dict())

    assert restored.label == "worker-2"
    assert restored.recorder.path == log
    assert restored.tool_results == {("job-1", 0): "tool output"}
    assert restored.plan.rules == harness.plan.rules
    assert restored.scripts.for_step("job-1", 1).report == "The answer."


def test_fake_activities_register_under_production_activity_names():
    fakes = fault_harness.build_fake_activities(fault_harness.Harness())
    assert {activity_type_name(fn) for fn in fakes} == {
        activity_type_name(fn) for fn in ALL_ACTIVITIES
    }
    # Storage Activities delegate to the real implementations; the LLM/tool
    # Activities are deterministic fakes and are never imported from
    # production code.
    assert not hasattr(fault_harness, "decide_next_action")
    assert not hasattr(fault_harness, "execute_tool")


def test_fault_injection_is_test_scoped_and_has_no_environment_toggle():
    source = Path(inspect.getsourcefile(fault_harness)).read_text(
        encoding="utf-8"
    )
    # No environment variable or ambient setting can enable faults.
    assert "getenv" not in source
    assert "os.environ" not in source
    # Production modules never reference the harness or a fault toggle.
    production_dir = Path(activities_module.__file__).resolve().parent
    for path in production_dir.glob("*.py"):
        text = path.read_text(encoding="utf-8")
        assert "fault_harness" not in text, path
        assert "FAULT_PLAN" not in text.upper(), path
        assert "FAULT_RULE" not in text.upper(), path
        assert "worker_process" not in text, path
    # Production Activities are never the fake closures.
    fake_fns = fault_harness.build_fake_activities(fault_harness.Harness())
    assert all(fn not in ALL_ACTIVITIES for fn in fake_fns)
