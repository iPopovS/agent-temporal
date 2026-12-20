"""Run deterministic Temporal recovery experiments.

Run from the repository root::

    python experiments/recovery_experiments.py

The script uses the existing Temporal server (``TEMPORAL_ADDRESS`` or
``localhost:7233``), starts a real simulator worker subprocess per scenario,
starts a real ``AgentJobWorkflow``, kills/restarts the worker where configured,
and writes raw measurements to ``experiments/results/``.

Scenarios:

* ``baseline`` - no failure.
* ``between_steps_kill`` - strict boundary: kill after the previous Activity's
  ``ActivityTaskCompleted`` and before the next Activity's
  ``ActivityTaskStarted``; verified from Workflow history.
* ``next_activity_gated_kill`` - gate-based: the next Activity has started and
  is blocked at a simulator gate. This is NOT the strict between-steps scenario.
* ``tool_kill`` - kill during ``execute_tool`` attempt 1.
* ``llm_kill`` - kill during ``decide_next_action`` attempt 1.
* ``lost_publish_ack`` - real publish succeeds, then a retryable lost-ack error.
* ``lost_publish_ack_kill`` - real publish succeeds, then blocks; worker killed.
* ``transient_retries`` - 3 attempts with ~1s and ~2s delays, final FAILED.
* ``permanent_error`` - 1 attempt, final FAILED.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import os
import platform
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = REPO_ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

import temporalio
from temporalio.client import Client

from openviking_agent.temporal.models import (
    ACTION_CALL_TOOL,
    ACTION_COMPLETE,
    STATUS_SUCCEEDED,
)
from openviking_agent.temporal.sim_harness import (
    Scenario,
    make_job,
    run_scenario,
    validate_between_steps_history,
    validate_next_activity_gated_history,
)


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


def build_scenarios(timeout_seconds: float = 60.0) -> list[Scenario]:
    """Build all recovery scenarios with fresh unique job ids."""
    scenarios: list[Scenario] = []

    scenarios.append(
        Scenario(
            name="baseline",
            config=_tool_then_complete_config(),
            job=make_job(),
            timeout_seconds=timeout_seconds,
            kill_point=None,
            metadata={"expected_status": STATUS_SUCCEEDED},
        )
    )

    between_config = _tool_then_complete_config()
    between_config["workflow_task_pause"] = {
        "on": "tool_result",
        "tool_name": "keyword_search",
        "index": 1,
        "timeout_seconds": 30.0,
    }
    scenarios.append(
        Scenario(
            name="between_steps_kill",
            config=between_config,
            job=make_job(),
            kill_trigger_file_name="workflow_task_pause.json",
            restart=True,
            timeout_seconds=timeout_seconds,
            task_timeout_seconds=2.0,
            capture_history_at_kill=True,
            history_validator=validate_between_steps_history,
            kill_point=(
                "after execute_tool step 0 ActivityTaskCompleted; before "
                "decide_next_action step 1 ActivityTaskScheduled/Started "
                "(workflow task paused before processing)"
            ),
            kill_landed_during=(
                "workflow task activation for execute_tool step 0 result "
                "(paused before workflow code runs)"
            ),
            metadata={
                "strict_between_steps": True,
                "next_activity_started_at_kill": False,
            },
        )
    )

    gated_config = _tool_then_complete_config()
    gated_config["gates"] = [
        {
            "activity": "decide_next_action",
            "step": 1,
            "attempt": 1,
            "timeout_seconds": 30.0,
        }
    ]
    scenarios.append(
        Scenario(
            name="next_activity_gated_kill",
            config=gated_config,
            job=make_job(),
            kill_trigger=lambda entry: (
                entry.get("activity") == "decide_next_action"
                and entry.get("step") == 1
                and entry.get("attempt") == 1
                and entry.get("outcome") == "gated"
            ),
            restart=True,
            timeout_seconds=timeout_seconds,
            capture_history_at_kill=True,
            history_validator=validate_next_activity_gated_history,
            kill_point=(
                "after execute_tool step 0 completed; decide_next_action "
                "step 1 Activity started and held at simulator gate"
            ),
            kill_landed_during="decide_next_action step 1 attempt 1 (gated)",
            metadata={
                "strict_between_steps": False,
                "next_activity_started_at_kill": True,
                "gate_based": True,
            },
        )
    )

    tool_kill_config = _tool_then_complete_config()
    tool_kill_config["delays"] = [
        {
            "activity": "execute_tool",
            "step": 0,
            "attempt": 1,
            "seconds": 30.0,
        }
    ]
    scenarios.append(
        Scenario(
            name="tool_kill",
            config=tool_kill_config,
            job=make_job(),
            kill_trigger=lambda entry: (
                entry.get("activity") == "execute_tool"
                and entry.get("step") == 0
                and entry.get("attempt") == 1
                and entry.get("outcome") == "started"
            ),
            restart=True,
            timeout_seconds=timeout_seconds,
            kill_point="during execute_tool step 0 attempt 1",
            kill_landed_during="execute_tool step 0 attempt 1",
        )
    )

    llm_kill_config = _tool_then_complete_config()
    llm_kill_config["delays"] = [
        {
            "activity": "decide_next_action",
            "step": 0,
            "attempt": 1,
            "seconds": 30.0,
        }
    ]
    scenarios.append(
        Scenario(
            name="llm_kill",
            config=llm_kill_config,
            job=make_job(),
            kill_trigger=lambda entry: (
                entry.get("activity") == "decide_next_action"
                and entry.get("step") == 0
                and entry.get("attempt") == 1
                and entry.get("outcome") == "started"
            ),
            restart=True,
            timeout_seconds=timeout_seconds,
            kill_point="during decide_next_action step 0 attempt 1",
            kill_landed_during="decide_next_action step 0 attempt 1",
        )
    )

    lost_ack_config = _complete_only_config()
    lost_ack_config["publish"] = {
        "lost_ack": "error",
        "lost_ack_attempts": [1],
    }
    scenarios.append(
        Scenario(
            name="lost_publish_ack",
            config=lost_ack_config,
            job=make_job(),
            timeout_seconds=timeout_seconds,
            kill_point=(
                "after publish_report real publish, before ack (retryable error)"
            ),
        )
    )

    lost_ack_kill_config = _complete_only_config()
    lost_ack_kill_config["publish"] = {
        "lost_ack": "block",
        "lost_ack_attempts": [1],
        "block_seconds": 30.0,
    }
    scenarios.append(
        Scenario(
            name="lost_publish_ack_kill",
            config=lost_ack_kill_config,
            job=make_job(),
            kill_trigger=lambda entry: (
                entry.get("activity") == "publish_report"
                and entry.get("attempt") == 1
                and entry.get("outcome") == "blocked"
            ),
            restart=True,
            timeout_seconds=timeout_seconds,
            kill_point=("after publish_report real publish, before ack (blocked)"),
            kill_landed_during="publish_report attempt 1 (blocked)",
        )
    )

    transient_config = _tool_then_complete_config()
    transient_config["errors"] = [
        {
            "activity": "execute_tool",
            "step": 0,
            "attempts": [1, 2, 3],
            "kind": "transient",
            "type": "TransientError",
            "message": "transient tool failure",
        }
    ]
    scenarios.append(
        Scenario(
            name="transient_retries",
            config=transient_config,
            job=make_job(),
            timeout_seconds=timeout_seconds,
            kill_point=None,
        )
    )

    permanent_config = _tool_then_complete_config()
    permanent_config["errors"] = [
        {
            "activity": "execute_tool",
            "step": 0,
            "attempts": [1],
            "kind": "permanent",
            "type": "InvalidInput",
            "message": "permanent tool failure",
        }
    ]
    scenarios.append(
        Scenario(
            name="permanent_error",
            config=permanent_config,
            job=make_job(),
            timeout_seconds=timeout_seconds,
            kill_point=None,
        )
    )

    return scenarios


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run deterministic Temporal recovery experiments."
    )
    parser.add_argument("--runs", type=int, default=1, help="Runs per scenario.")
    parser.add_argument(
        "--scenario",
        action="append",
        default=None,
        help="Scenario name to run (repeatable). Default: all.",
    )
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
        default=60.0,
        help="Per-scenario timeout in seconds.",
    )
    return parser.parse_args(argv)


def _error_result(
    scenario: Scenario, run_index: int, exc: BaseException
) -> dict[str, Any]:
    return {
        "run_index": run_index,
        "scenario": scenario.name,
        "status": "ERROR",
        "error": f"{type(exc).__name__}: {exc}",
        "steps_completed": None,
        "report": None,
        "report_uri": None,
        "publication": None,
        "result": None,
        "measurements": {},
        "simulator_log": [],
        "attempt_timestamps": [],
        "sqlite_rows_total": None,
        "sqlite_rows_for_key": None,
        "worker_pids": [],
        "worker_starts": [],
        "trigger_entry": None,
        "trigger_source": None,
        "history_at_kill": None,
        "kill_point": scenario.kill_point,
        "kill_landed_during": scenario.kill_landed_during,
        "task_timeout_seconds": scenario.task_timeout_seconds,
        "timeout_overrides": {
            "decide_timeout_seconds": scenario.job.decide_timeout_seconds,
            "tool_timeout_seconds": scenario.job.tool_timeout_seconds,
            "storage_timeout_seconds": scenario.job.storage_timeout_seconds,
        },
        "job": {
            "job_id": scenario.job.job_id,
            "tenant_id": scenario.job.tenant_id,
            "question": scenario.job.question,
        },
        "config": scenario.config,
        "metadata": scenario.metadata,
    }


def _print_result(result: dict[str, Any]) -> None:
    measurements = result.get("measurements") or {}
    print(
        f"  status={result.get('status')} "
        f"completion={measurements.get('completion_time_seconds')} "
        f"kill_to_restart={measurements.get('kill_to_restart_seconds')} "
        f"restart_to_resumed={measurements.get('restart_to_resumed_seconds')} "
        f"repeated_llm={measurements.get('repeated_llm_calls')} "
        f"repeated_tool={measurements.get('repeated_tool_calls')} "
        f"duplicates={measurements.get('duplicate_logical_publications')}",
        flush=True,
    )


CSV_FIELDS = [
    "run_index",
    "scenario",
    "status",
    "error",
    "steps_completed",
    "completion_time_seconds",
    "baseline_completion_time_seconds",
    "completion_time_overhead_seconds",
    "kill_to_restart_seconds",
    "kill_completion_to_restart_seconds",
    "restart_to_resumed_seconds",
    "restart_to_completion_seconds",
    "trigger_to_kill_seconds",
    "repeated_llm_calls",
    "repeated_tool_calls",
    "repeated_publish_calls",
    "duplicate_logical_publications",
    "publication_duplicate_flag",
    "sqlite_rows_total",
    "sqlite_rows_for_key",
    "kill_point",
    "kill_landed_during",
    "task_timeout_seconds",
    "worker_pids",
]


def _write_csv(path: Path, results: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_FIELDS)
        writer.writeheader()
        for result in results:
            measurements = result.get("measurements") or {}
            writer.writerow(
                {
                    "run_index": result.get("run_index"),
                    "scenario": result.get("scenario"),
                    "status": result.get("status"),
                    "error": result.get("error"),
                    "steps_completed": result.get("steps_completed"),
                    "completion_time_seconds": measurements.get(
                        "completion_time_seconds"
                    ),
                    "baseline_completion_time_seconds": result.get(
                        "baseline_completion_time_seconds"
                    ),
                    "completion_time_overhead_seconds": result.get(
                        "completion_time_overhead_seconds"
                    ),
                    "kill_to_restart_seconds": measurements.get(
                        "kill_to_restart_seconds"
                    ),
                    "kill_completion_to_restart_seconds": measurements.get(
                        "kill_completion_to_restart_seconds"
                    ),
                    "restart_to_resumed_seconds": measurements.get(
                        "restart_to_resumed_seconds"
                    ),
                    "restart_to_completion_seconds": measurements.get(
                        "restart_to_completion_seconds"
                    ),
                    "trigger_to_kill_seconds": measurements.get(
                        "trigger_to_kill_seconds"
                    ),
                    "repeated_llm_calls": measurements.get("repeated_llm_calls"),
                    "repeated_tool_calls": measurements.get("repeated_tool_calls"),
                    "repeated_publish_calls": measurements.get(
                        "repeated_publish_calls"
                    ),
                    "duplicate_logical_publications": measurements.get(
                        "duplicate_logical_publications"
                    ),
                    "publication_duplicate_flag": measurements.get(
                        "publication_duplicate_flag"
                    ),
                    "sqlite_rows_total": result.get("sqlite_rows_total"),
                    "sqlite_rows_for_key": result.get("sqlite_rows_for_key"),
                    "kill_point": result.get("kill_point"),
                    "kill_landed_during": result.get("kill_landed_during"),
                    "task_timeout_seconds": result.get("task_timeout_seconds"),
                    "worker_pids": ";".join(
                        str(pid) for pid in result.get("worker_pids", [])
                    ),
                }
            )


async def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    all_scenarios = build_scenarios(args.timeout)
    selected: set[str] | None = None
    if args.scenario:
        selected = set(args.scenario)
        known = {scenario.name for scenario in all_scenarios}
        unknown = selected - known
        if unknown:
            raise SystemExit(
                f"unknown scenario(s): {', '.join(sorted(unknown))}; "
                f"known: {', '.join(sorted(known))}"
            )
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    client = await Client.connect(args.address)
    results: list[dict[str, Any]] = []
    errors = 0
    for run_index in range(args.runs):
        run_results: list[dict[str, Any]] = []
        # Rebuild scenarios per run so every job gets a fresh deadline and
        # unique job id; otherwise later runs start with expired deadlines.
        scenarios = build_scenarios(args.timeout)
        if selected is not None:
            scenarios = [
                scenario for scenario in scenarios if scenario.name in selected
            ]
        for scenario in scenarios:
            print(
                f"Running run={run_index} scenario={scenario.name} ...",
                flush=True,
            )
            try:
                result = await run_scenario(client, scenario, address=args.address)
                result["run_index"] = run_index
                run_results.append(result)
                _print_result(result)
            except Exception as exc:  # noqa: BLE001 - record and continue
                errors += 1
                error_result = _error_result(scenario, run_index, exc)
                run_results.append(error_result)
                print(f"  ERROR {type(exc).__name__}: {exc}", flush=True)
        baseline = next(
            (
                result
                for result in run_results
                if result.get("scenario") == "baseline"
                and result.get("status") == STATUS_SUCCEEDED
            ),
            None,
        )
        baseline_completion = (
            (baseline.get("measurements") or {}).get("completion_time_seconds")
            if baseline
            else None
        )
        for result in run_results:
            result["baseline_completion_time_seconds"] = baseline_completion
            completion = (result.get("measurements") or {}).get(
                "completion_time_seconds"
            )
            result["completion_time_overhead_seconds"] = (
                completion - baseline_completion
                if completion is not None and baseline_completion is not None
                else None
            )
        results.extend(run_results)

    payload = {
        "generated_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
        "temporal_address": args.address,
        "runs": args.runs,
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "temporalio": getattr(temporalio, "__version__", "unknown"),
        },
        "results": results,
    }
    json_path = output_dir / "recovery_experiments.json"
    json_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n",
        encoding="utf-8",
    )
    csv_path = output_dir / "recovery_experiments.csv"
    _write_csv(csv_path, results)
    print(f"Wrote {json_path}", flush=True)
    print(f"Wrote {csv_path}", flush=True)
    if errors:
        print(f"{errors} scenario run(s) failed", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
