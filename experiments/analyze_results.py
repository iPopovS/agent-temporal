"""Regenerate summary tables and charts from raw experiment results.

Run from the repository root::

    python experiments/analyze_results.py

Reads ``experiments/results/recovery_experiments.json`` (simulated) and
``experiments/results/real_llm_experiments.json`` (real LLM), verifies the
publication idempotency invariants, and writes:

* ``experiments/results/summary.json``
* ``experiments/results/summary.md``
* ``experiments/charts/*.png``

p50/p95 use the nearest-rank method on the available observations; the number
of observations ``n`` is reported alongside every percentile.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RESULTS_DIR = REPO_ROOT / "experiments" / "results"
DEFAULT_CHARTS_DIR = REPO_ROOT / "experiments" / "charts"


def _load_json(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def _nearest_rank(ordered: list[float], percentile: float) -> float:
    rank = max(1, min(len(ordered), math.ceil(percentile / 100.0 * len(ordered))))
    return ordered[rank - 1]


def _stats(values: list[Any]) -> dict[str, Any]:
    clean = [float(value) for value in values if value is not None]
    if not clean:
        return {
            "n": 0,
            "p50": None,
            "p95": None,
            "mean": None,
            "min": None,
            "max": None,
        }
    ordered = sorted(clean)
    return {
        "n": len(ordered),
        "p50": _nearest_rank(ordered, 50),
        "p95": _nearest_rank(ordered, 95),
        "mean": sum(ordered) / len(ordered),
        "min": ordered[0],
        "max": ordered[-1],
    }


def _expected_publication_id(job_id: str) -> str:
    key = f"{job_id}:publish:final"
    return "pub-" + hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]


def _fmt(value: Any, digits: int = 3) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, float):
        return f"{value:.{digits}f}"
    return str(value)


def summarize_simulated(payload: dict[str, Any]) -> dict[str, Any]:
    results = payload.get("results") or []
    by_scenario: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for result in results:
        by_scenario[str(result.get("scenario"))].append(result)

    scenarios: dict[str, Any] = {}
    publishing_runs = 0
    expected_ids_ok = True
    duplicate_total = 0
    max_rows_for_key = 0
    for name, rows in by_scenario.items():
        measurements = [row.get("measurements") or {} for row in rows]
        pub_ids: list[str] = []
        pub_flags: list[Any] = []
        publication_rows: list[dict[str, Any]] = []
        rows_for_key: list[Any] = []
        dup_values: list[Any] = []
        scenario_ids_ok = True
        for row in rows:
            pub = row.get("publication")
            if pub:
                pub_ids.append(str(pub.get("publication_id")))
                pub_flags.append(pub.get("duplicate"))
                publication_rows.append(
                    {
                        "scenario": name,
                        "run_index": row.get("run_index"),
                        "job_id": row.get("job_id"),
                        "publication_id": pub.get("publication_id"),
                        "sqlite_rows_for_key": row.get("sqlite_rows_for_key"),
                        "duplicate_logical_publications": (
                            row.get("measurements") or {}
                        ).get("duplicate_logical_publications"),
                    }
                )
                publishing_runs += 1
                if pub.get("publication_id") != _expected_publication_id(
                    str(row.get("job_id"))
                ):
                    scenario_ids_ok = False
                    expected_ids_ok = False
            rows_for_key.append(row.get("sqlite_rows_for_key"))
            dup_values.append(
                (row.get("measurements") or {}).get("duplicate_logical_publications")
            )
        duplicate_total += sum(int(value or 0) for value in dup_values)
        max_rows_for_key = max(
            max_rows_for_key,
            max([int(value or 0) for value in rows_for_key] or [0]),
        )
        scenarios[name] = {
            "n": len(rows),
            "statuses": dict(Counter(str(row.get("status")) for row in rows)),
            "completion_time_seconds": _stats(
                [m.get("completion_time_seconds") for m in measurements]
            ),
            "completion_time_overhead_seconds": _stats(
                [row.get("completion_time_overhead_seconds") for row in rows]
            ),
            "recovery": {
                "kill_to_restart_seconds": _stats(
                    [m.get("kill_to_restart_seconds") for m in measurements]
                ),
                "restart_to_resumed_seconds": _stats(
                    [m.get("restart_to_resumed_seconds") for m in measurements]
                ),
                "restart_to_completion_seconds": _stats(
                    [m.get("restart_to_completion_seconds") for m in measurements]
                ),
                "trigger_to_kill_seconds": _stats(
                    [m.get("trigger_to_kill_seconds") for m in measurements]
                ),
            },
            "repeated_calls": {
                "llm": _stats([m.get("repeated_llm_calls") for m in measurements]),
                "tool": _stats([m.get("repeated_tool_calls") for m in measurements]),
                "publish": _stats(
                    [m.get("repeated_publish_calls") for m in measurements]
                ),
            },
            "duplicate_logical_publications": {
                "total": sum(int(value or 0) for value in dup_values),
                "max": max([int(value or 0) for value in dup_values] or [0]),
                "values": dup_values,
            },
            "sqlite_rows_for_key": {
                "values": rows_for_key,
                "max": max([int(value or 0) for value in rows_for_key] or [0]),
            },
            "publication_ids": pub_ids,
            "publication_duplicate_flags": pub_flags,
            "publication_rows": publication_rows,
            "expected_publication_ids_ok": scenario_ids_ok,
        }

    return {
        "source": "experiments/results/recovery_experiments.json",
        "generated_at": payload.get("generated_at"),
        "runs": payload.get("runs"),
        "environment": payload.get("environment"),
        "scenarios": scenarios,
        "publication_verification": {
            "publishing_runs": publishing_runs,
            "expected_ids_ok": expected_ids_ok,
            "duplicate_logical_publications_total": duplicate_total,
            "sqlite_rows_for_key_max": max_rows_for_key,
        },
    }


def summarize_real_llm(payload: dict[str, Any]) -> dict[str, Any]:
    results = payload.get("results") or []
    by_scenario: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for result in results:
        by_scenario[str(result.get("scenario"))].append(result)

    scenarios: dict[str, Any] = {}
    expected_ids_ok = True
    duplicate_total = 0
    for name, rows in by_scenario.items():
        measurements = [row.get("measurements") or {} for row in rows]
        token_usage = [m.get("token_usage") or {} for m in measurements]
        pub_ids: list[str] = []
        pub_flags: list[Any] = []
        publication_rows: list[dict[str, Any]] = []
        rows_for_key: list[Any] = []
        dup_values: list[Any] = []
        scenario_ids_ok = True
        for row in rows:
            pub = row.get("publication")
            if pub:
                pub_ids.append(str(pub.get("publication_id")))
                pub_flags.append(pub.get("duplicate"))
                publication_rows.append(
                    {
                        "scenario": name,
                        "run_index": row.get("run_index"),
                        "job_id": row.get("job_id"),
                        "publication_id": pub.get("publication_id"),
                        "sqlite_rows_for_key": row.get("sqlite_rows_for_key"),
                        "duplicate_logical_publications": row.get(
                            "duplicate_logical_publications"
                        ),
                    }
                )
                if pub.get("publication_id") != _expected_publication_id(
                    str(row.get("job_id"))
                ):
                    scenario_ids_ok = False
                    expected_ids_ok = False
            rows_for_key.append(row.get("sqlite_rows_for_key"))
            dup_values.append(row.get("duplicate_logical_publications"))
        duplicate_total += sum(int(value or 0) for value in dup_values)

        additional_calls = sum(
            int(m.get("repeated_llm_calls") or 0) for m in measurements
        )
        additional_tokens = 0
        for measurement in measurements:
            for call in measurement.get("llm_usage_by_call") or []:
                if int(call.get("attempt") or 1) > 1 and call.get("available"):
                    additional_tokens += int(call.get("total") or 0)

        attempt_1_usage_observable = None
        if name == "llm_kill":
            attempt_1_usage_observable = all(
                any(
                    call.get("step_number") == 0 and call.get("attempt") == 1
                    for call in (m.get("llm_usage_by_call") or [])
                )
                for m in measurements
            )

        scenarios[name] = {
            "n": len(rows),
            "statuses": dict(Counter(str(row.get("status")) for row in rows)),
            "answers": [row.get("answer") for row in rows],
            "duration_seconds": _stats([row.get("duration_seconds") for row in rows]),
            "llm_attempts": _stats([m.get("llm_attempts") for m in measurements]),
            "llm_completed_calls": _stats(
                [m.get("llm_completed_calls") for m in measurements]
            ),
            "tool_attempts": _stats([m.get("tool_attempts") for m in measurements]),
            "publish_attempts": _stats(
                [m.get("publish_attempts") for m in measurements]
            ),
            "repeated_llm_calls": _stats(
                [m.get("repeated_llm_calls") for m in measurements]
            ),
            "repeated_tool_calls": _stats(
                [m.get("repeated_tool_calls") for m in measurements]
            ),
            "repeated_publish_calls": _stats(
                [m.get("repeated_publish_calls") for m in measurements]
            ),
            "token_usage_available": all(
                bool(m.get("token_usage_available")) for m in measurements
            ),
            "token_usage": {
                "input": sum(int(t.get("input") or 0) for t in token_usage),
                "output": sum(int(t.get("output") or 0) for t in token_usage),
                "total": sum(int(t.get("total") or 0) for t in token_usage),
            },
            "llm_usage_by_call": [
                call
                for m in measurements
                for call in (m.get("llm_usage_by_call") or [])
            ],
            "additional_llm_calls_due_to_recovery": additional_calls,
            "observed_additional_tokens_due_to_recovery": additional_tokens,
            "sqlite_rows_for_key": {
                "values": rows_for_key,
                "max": max([int(value or 0) for value in rows_for_key] or [0]),
            },
            "duplicate_logical_publications": {
                "total": sum(int(value or 0) for value in dup_values),
                "max": max([int(value or 0) for value in dup_values] or [0]),
            },
            "publication_ids": pub_ids,
            "publication_duplicate_flags": pub_flags,
            "publication_rows": publication_rows,
            "expected_publication_ids_ok": scenario_ids_ok,
            "kill_to_restart_seconds": _stats(
                [row.get("kill_to_restart_seconds") for row in rows]
            ),
            "restart_to_resumed_seconds": _stats(
                [row.get("restart_to_resumed_seconds") for row in rows]
            ),
            "restart_to_completion_seconds": _stats(
                [row.get("restart_to_completion_seconds") for row in rows]
            ),
            "decide_timeout_seconds": [
                row.get("decide_timeout_seconds") for row in rows
            ],
            "kill_point": [row.get("kill_point") for row in rows],
            "attempt_1_usage_observable": attempt_1_usage_observable,
        }

    return {
        "source": "experiments/results/real_llm_experiments.json",
        "generated_at": payload.get("generated_at"),
        "runs": payload.get("runs"),
        "environment": payload.get("environment"),
        "model": (payload.get("environment") or {}).get("model"),
        "pricing": payload.get("pricing"),
        "pricing_note": payload.get("pricing_note"),
        "scenarios": scenarios,
        "verification": {
            "expected_ids_ok": expected_ids_ok,
            "duplicate_logical_publications_total": duplicate_total,
        },
    }


def verify(simulated: dict[str, Any], real_llm: dict[str, Any] | None) -> list[str]:
    errors: list[str] = []
    expected_statuses = {
        "baseline": {"SUCCEEDED"},
        "between_steps_kill": {"SUCCEEDED"},
        "next_activity_gated_kill": {"SUCCEEDED"},
        "tool_kill": {"SUCCEEDED"},
        "llm_kill": {"SUCCEEDED"},
        "lost_publish_ack": {"SUCCEEDED"},
        "lost_publish_ack_kill": {"SUCCEEDED"},
        "transient_retries": {"FAILED"},
        "permanent_error": {"FAILED"},
    }
    for name, scenario in simulated["scenarios"].items():
        statuses = set(scenario["statuses"])
        if name in expected_statuses and statuses != expected_statuses[name]:
            errors.append(f"simulated {name}: unexpected statuses {statuses}")
        if scenario["duplicate_logical_publications"]["total"] != 0:
            errors.append(f"simulated {name}: duplicate logical publications")
        if scenario["sqlite_rows_for_key"]["max"] > 1:
            errors.append(f"simulated {name}: sqlite_rows_for_key > 1")
        if not scenario["expected_publication_ids_ok"]:
            errors.append(f"simulated {name}: publication id mismatch")
        if name in {"transient_retries", "permanent_error"}:
            if scenario["sqlite_rows_for_key"]["max"] != 0:
                errors.append(f"simulated {name}: expected 0 publication rows")
        elif scenario["sqlite_rows_for_key"]["max"] != 1:
            errors.append(f"simulated {name}: expected 1 publication row")
    verification = simulated["publication_verification"]
    if verification["duplicate_logical_publications_total"] != 0:
        errors.append("simulated: duplicate logical publications total != 0")
    if verification["sqlite_rows_for_key_max"] > 1:
        errors.append("simulated: sqlite_rows_for_key_max > 1")
    if not verification["expected_ids_ok"]:
        errors.append("simulated: expected publication ids mismatch")

    if real_llm is not None:
        for name, scenario in real_llm["scenarios"].items():
            if set(scenario["statuses"]) != {"SUCCEEDED"}:
                errors.append(
                    f"real_llm {name}: unexpected statuses {scenario['statuses']}"
                )
            if scenario["duplicate_logical_publications"]["total"] != 0:
                errors.append(f"real_llm {name}: duplicate logical publications")
            if scenario["sqlite_rows_for_key"]["max"] != 1:
                errors.append(f"real_llm {name}: expected 1 publication row")
            if not scenario["expected_publication_ids_ok"]:
                errors.append(f"real_llm {name}: publication id mismatch")
        if real_llm["verification"]["duplicate_logical_publications_total"] != 0:
            errors.append("real_llm: duplicate logical publications total != 0")
        if not real_llm["verification"]["expected_ids_ok"]:
            errors.append("real_llm: expected publication ids mismatch")
    return errors


def plot_completion_time(simulated: dict[str, Any], charts_dir: Path) -> Path:
    rows = []
    for name, scenario in simulated["scenarios"].items():
        stats = scenario["completion_time_seconds"]
        rows.append(
            {
                "scenario": name,
                "n": stats["n"],
                "p50": stats["p50"],
                "p95": stats["p95"],
            }
        )
    df = pd.DataFrame(rows)
    fig, ax = plt.subplots(figsize=(10, 6))
    y = list(range(len(df)))
    ax.barh(y, df["p50"], color="#4C78A8", label="p50")
    ax.scatter(df["p95"], y, color="black", marker="|", s=200, label="p95")
    ax.set_yticks(y)
    ax.set_yticklabels(df["scenario"])
    ax.invert_yaxis()
    ax.set_xlabel("Completion time (s)")
    ax.set_title("Simulated completion time by scenario (p50, p95; n=5)")
    ax.set_xlim(0, float(df["p95"].max()) * 1.8)
    for index, row in df.iterrows():
        ax.text(
            float(row["p50"]) + 0.05,
            index,
            f"p50={row['p50']:.2f}s, p95={row['p95']:.2f}s (n={int(row['n'])})",
            va="center",
            fontsize=8,
        )
    ax.legend(loc="lower right")
    fig.tight_layout()
    path = charts_dir / "completion_time_by_scenario.png"
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def plot_recovery_time(simulated: dict[str, Any], charts_dir: Path) -> Path | None:
    rows = []
    for name, scenario in simulated["scenarios"].items():
        recovery = scenario["recovery"]
        if recovery["kill_to_restart_seconds"]["n"] == 0:
            continue
        rows.append(
            {
                "scenario": name,
                "n": recovery["kill_to_restart_seconds"]["n"],
                "kill_to_restart_p50": recovery["kill_to_restart_seconds"]["p50"],
                "kill_to_restart_p95": recovery["kill_to_restart_seconds"]["p95"],
                "kill_to_restart_min": recovery["kill_to_restart_seconds"]["min"],
                "restart_to_resumed_p50": recovery["restart_to_resumed_seconds"]["p50"],
                "restart_to_resumed_p95": recovery["restart_to_resumed_seconds"]["p95"],
                "restart_to_resumed_min": recovery["restart_to_resumed_seconds"]["min"],
                "restart_to_completion_p50": recovery["restart_to_completion_seconds"][
                    "p50"
                ],
                "restart_to_completion_p95": recovery["restart_to_completion_seconds"][
                    "p95"
                ],
                "restart_to_completion_min": recovery["restart_to_completion_seconds"][
                    "min"
                ],
            }
        )
    if not rows:
        return None
    df = pd.DataFrame(rows)
    fig, ax = plt.subplots(figsize=(12, 6))
    x = list(range(len(df)))
    width = 0.25
    metrics = [
        ("kill_to_restart", "kill→restart", "#4C78A8"),
        ("restart_to_resumed", "restart→resumed", "#F58518"),
        ("restart_to_completion", "restart→completion", "#54A24B"),
    ]
    for offset, (key, label, color) in enumerate(metrics):
        p50 = df[f"{key}_p50"].astype(float)
        p95 = df[f"{key}_p95"].astype(float)
        low = df[f"{key}_min"].astype(float)
        positions = [value + (offset - 1) * width for value in x]
        ax.bar(
            positions,
            p50,
            width=width,
            color=color,
            label=label,
            yerr=[p50 - low, p95 - p50],
            capsize=3,
        )
    ax.set_xticks(x)
    ax.set_xticklabels(df["scenario"], rotation=15, ha="right")
    ax.set_ylabel("Time (s)")
    ax.set_title("Recovery time components (p50 bars, p95 upper error; n=5)")
    ax.legend()
    fig.tight_layout()
    path = charts_dir / "recovery_time_components.png"
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def plot_repeated_calls(simulated: dict[str, Any], charts_dir: Path) -> Path:
    rows = []
    for name, scenario in simulated["scenarios"].items():
        repeated = scenario["repeated_calls"]
        rows.append(
            {
                "scenario": name,
                "llm_mean": repeated["llm"]["mean"],
                "tool_mean": repeated["tool"]["mean"],
                "publish_mean": repeated["publish"]["mean"],
            }
        )
    df = pd.DataFrame(rows)
    fig, ax = plt.subplots(figsize=(12, 6))
    x = list(range(len(df)))
    width = 0.25
    for offset, (key, label, color) in enumerate(
        [
            ("llm_mean", "Repeated LLM calls", "#4C78A8"),
            ("tool_mean", "Repeated tool calls", "#F58518"),
            ("publish_mean", "Repeated publish calls", "#54A24B"),
        ]
    ):
        positions = [value + (offset - 1) * width for value in x]
        ax.bar(positions, df[key], width=width, color=color, label=label)
    ax.set_xticks(x)
    ax.set_xticklabels(df["scenario"], rotation=15, ha="right")
    ax.set_ylabel("Mean repeated calls per run")
    ax.set_title("Repeated physical calls by scenario (mean per run; n=5)")
    ax.legend()
    fig.tight_layout()
    path = charts_dir / "repeated_calls_by_scenario.png"
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def plot_duplicate_publications(simulated: dict[str, Any], charts_dir: Path) -> Path:
    rows = []
    for name, scenario in simulated["scenarios"].items():
        rows.append(
            {
                "scenario": name,
                "sqlite_rows_for_key_max": scenario["sqlite_rows_for_key"]["max"],
                "duplicate_logical_publications_total": scenario[
                    "duplicate_logical_publications"
                ]["total"],
            }
        )
    df = pd.DataFrame(rows)
    fig, ax = plt.subplots(figsize=(12, 6))
    x = list(range(len(df)))
    width = 0.35
    ax.bar(
        [value - width / 2 for value in x],
        df["sqlite_rows_for_key_max"],
        width=width,
        color="#4C78A8",
        label="SQLite rows for key (max)",
    )
    ax.bar(
        [value + width / 2 for value in x],
        df["duplicate_logical_publications_total"],
        width=width,
        color="#E45756",
        label="Duplicate logical publications (total)",
    )
    ax.set_xticks(x)
    ax.set_xticklabels(df["scenario"], rotation=15, ha="right")
    ax.set_ylabel("Count")
    ax.set_title("Publication idempotency by scenario (n=5)")
    ax.legend()
    fig.tight_layout()
    path = charts_dir / "duplicate_publications.png"
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def plot_real_llm_tokens(
    real_llm: dict[str, Any] | None, charts_dir: Path
) -> Path | None:
    if real_llm is None:
        return None
    rows = []
    for name, scenario in real_llm["scenarios"].items():
        for call in scenario["llm_usage_by_call"]:
            if not call.get("available"):
                continue
            rows.append(
                {
                    "label": (
                        f"{name} step {call.get('step_number')} "
                        f"attempt {call.get('attempt')}"
                    ),
                    "input": call.get("input") or 0,
                    "output": call.get("output") or 0,
                }
            )
    if not rows:
        return None
    df = pd.DataFrame(rows)
    fig, ax = plt.subplots(figsize=(12, 6))
    x = list(range(len(df)))
    width = 0.35
    ax.bar(
        [value - width / 2 for value in x],
        df["input"],
        width=width,
        color="#4C78A8",
        label="Input tokens",
    )
    ax.bar(
        [value + width / 2 for value in x],
        df["output"],
        width=width,
        color="#F58518",
        label="Output tokens",
    )
    ax.set_xticks(x)
    ax.set_xticklabels(df["label"], rotation=20, ha="right")
    ax.set_ylabel("Tokens")
    ax.set_title("Real-LLM token usage per observed call")
    ax.legend()
    fig.tight_layout()
    path = charts_dir / "real_llm_tokens.png"
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def write_summary_md(
    simulated: dict[str, Any],
    real_llm: dict[str, Any] | None,
    errors: list[str],
    path: Path,
) -> None:
    lines: list[str] = []
    lines.append("# Experiment summary")
    lines.append("")
    lines.append(
        "p50/p95 use the nearest-rank method on the available observations; "
        "`n` is reported alongside every percentile."
    )
    lines.append("")
    lines.append("## Simulated recovery experiments")
    lines.append("")
    lines.append(
        f"Source: `{simulated['source']}`; runs: {simulated['runs']}; "
        f"generated at: {simulated['generated_at']}."
    )
    lines.append("")
    lines.append("### Completion time with and without failure")
    lines.append("")
    lines.append(
        "| Scenario | n | Statuses | Completion p50 (s) | Completion p95 (s) | "
        "Mean (s) | Min (s) | Max (s) | Overhead p50 (s) | Overhead p95 (s) |"
    )
    lines.append(
        "| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    )
    for name, scenario in simulated["scenarios"].items():
        completion = scenario["completion_time_seconds"]
        overhead = scenario["completion_time_overhead_seconds"]
        statuses = ", ".join(
            f"{status}={count}" for status, count in scenario["statuses"].items()
        )
        lines.append(
            f"| {name} | {scenario['n']} | {statuses} | "
            f"{_fmt(completion['p50'])} | {_fmt(completion['p95'])} | "
            f"{_fmt(completion['mean'])} | {_fmt(completion['min'])} | "
            f"{_fmt(completion['max'])} | {_fmt(overhead['p50'])} | "
            f"{_fmt(overhead['p95'])} |"
        )
    lines.append("")
    lines.append("### Recovery time after worker restart")
    lines.append("")
    lines.append(
        "| Scenario | n | kill→restart p50 (s) | kill→restart p95 (s) | "
        "restart→resumed p50 (s) | restart→resumed p95 (s) | "
        "restart→completion p50 (s) | restart→completion p95 (s) |"
    )
    lines.append("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for name, scenario in simulated["scenarios"].items():
        recovery = scenario["recovery"]
        if recovery["kill_to_restart_seconds"]["n"] == 0:
            continue
        lines.append(
            f"| {name} | {recovery['kill_to_restart_seconds']['n']} | "
            f"{_fmt(recovery['kill_to_restart_seconds']['p50'])} | "
            f"{_fmt(recovery['kill_to_restart_seconds']['p95'])} | "
            f"{_fmt(recovery['restart_to_resumed_seconds']['p50'])} | "
            f"{_fmt(recovery['restart_to_resumed_seconds']['p95'])} | "
            f"{_fmt(recovery['restart_to_completion_seconds']['p50'])} | "
            f"{_fmt(recovery['restart_to_completion_seconds']['p95'])} |"
        )
    lines.append("")
    lines.append("### Repeated physical calls")
    lines.append("")
    lines.append(
        "| Scenario | n | Repeated LLM mean | Repeated LLM max | "
        "Repeated tool mean | Repeated tool max | Repeated publish mean | "
        "Repeated publish max |"
    )
    lines.append("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for name, scenario in simulated["scenarios"].items():
        repeated = scenario["repeated_calls"]
        lines.append(
            f"| {name} | {scenario['n']} | "
            f"{_fmt(repeated['llm']['mean'])} | {_fmt(repeated['llm']['max'])} | "
            f"{_fmt(repeated['tool']['mean'])} | {_fmt(repeated['tool']['max'])} | "
            f"{_fmt(repeated['publish']['mean'])} | "
            f"{_fmt(repeated['publish']['max'])} |"
        )
    lines.append("")
    lines.append("### Duplicate logical publications")
    lines.append("")
    lines.append(
        "| Scenario | n | SQLite rows for key (values) | "
        "Duplicate logical publications (total) | Publication IDs | "
        "Expected IDs ok | Duplicate flags |"
    )
    lines.append("| --- | ---: | --- | ---: | ---: | --- | --- |")
    for name, scenario in simulated["scenarios"].items():
        rows = ", ".join(
            str(value) for value in scenario["sqlite_rows_for_key"]["values"]
        )
        flags = ", ".join(
            str(value) for value in scenario["publication_duplicate_flags"]
        )
        lines.append(
            f"| {name} | {scenario['n']} | {rows} | "
            f"{scenario['duplicate_logical_publications']['total']} | "
            f"{len(scenario['publication_ids'])} | "
            f"{scenario['expected_publication_ids_ok']} | {flags or 'n/a'} |"
        )
    lines.append("")
    lines.append("### Publication IDs by run")
    lines.append("")
    lines.append(
        "| Scenario | Run | Job ID | Publication ID | SQLite rows for key | "
        "Duplicate logical publications |"
    )
    lines.append("| --- | ---: | --- | --- | ---: | ---: |")
    for name, scenario in simulated["scenarios"].items():
        for row in scenario["publication_rows"]:
            lines.append(
                f"| {row['scenario']} | {row['run_index']} | {row['job_id']} | "
                f"{row['publication_id']} | {row['sqlite_rows_for_key']} | "
                f"{row['duplicate_logical_publications']} |"
            )
    lines.append("")

    if real_llm is not None:
        lines.append("## Real-LLM experiments")
        lines.append("")
        lines.append(
            f"Source: `{real_llm['source']}`; runs: {real_llm['runs']}; "
            f"model: `{real_llm['model']}`; generated at: "
            f"{real_llm['generated_at']}."
        )
        lines.append("")
        lines.append(f"Pricing: {real_llm['pricing_note']}")
        lines.append("")
        lines.append("### Real-LLM job results")
        lines.append("")
        lines.append(
            "| Scenario | n | Status | Answer | Duration (s) | LLM attempts | "
            "LLM completed | Repeated LLM | Tool attempts | Publish attempts | "
            "SQLite rows | Duplicate logical pubs | Publication ID |"
        )
        lines.append(
            "| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | "
            "---: | ---: | ---: | --- |"
        )
        for name, scenario in real_llm["scenarios"].items():
            answers = "; ".join(str(answer) for answer in scenario["answers"])
            pub_ids = ", ".join(scenario["publication_ids"]) or "n/a"
            lines.append(
                f"| {name} | {scenario['n']} | "
                f"{', '.join(scenario['statuses'])} | {answers} | "
                f"{_fmt(scenario['duration_seconds']['p50'])} | "
                f"{_fmt(scenario['llm_attempts']['p50'], 0)} | "
                f"{_fmt(scenario['llm_completed_calls']['p50'], 0)} | "
                f"{_fmt(scenario['repeated_llm_calls']['p50'], 0)} | "
                f"{_fmt(scenario['tool_attempts']['p50'], 0)} | "
                f"{_fmt(scenario['publish_attempts']['p50'], 0)} | "
                f"{scenario['sqlite_rows_for_key']['max']} | "
                f"{scenario['duplicate_logical_publications']['total']} | "
                f"{pub_ids} |"
            )
        lines.append("")
        lines.append("### Real-LLM tokens and recovery")
        lines.append("")
        lines.append(
            "| Scenario | Input tokens | Output tokens | Total tokens | "
            "Additional LLM calls due to recovery | "
            "Observed additional tokens due to recovery | "
            "kill→restart (s) | restart→resumed (s) | "
            "restart→completion (s) | Decide timeout (s) | "
            "Attempt 1 usage observable |"
        )
        lines.append(
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | "
            "---: | --- |"
        )
        for name, scenario in real_llm["scenarios"].items():
            tokens = scenario["token_usage"]
            lines.append(
                f"| {name} | {tokens['input']} | {tokens['output']} | "
                f"{tokens['total']} | "
                f"{scenario['additional_llm_calls_due_to_recovery']} | "
                f"{scenario['observed_additional_tokens_due_to_recovery']} | "
                f"{_fmt(scenario['kill_to_restart_seconds']['p50'])} | "
                f"{_fmt(scenario['restart_to_resumed_seconds']['p50'])} | "
                f"{_fmt(scenario['restart_to_completion_seconds']['p50'])} | "
                f"{_fmt(scenario['decide_timeout_seconds'][0])} | "
                f"{scenario['attempt_1_usage_observable']} |"
            )
        lines.append("")
        lines.append("### Real-LLM token usage by observed call")
        lines.append("")
        lines.append(
            "| Scenario | Step | Attempt | Input tokens | Output tokens | "
            "Total tokens | Model |"
        )
        lines.append("| --- | ---: | ---: | ---: | ---: | ---: | --- |")
        for name, scenario in real_llm["scenarios"].items():
            for call in scenario["llm_usage_by_call"]:
                lines.append(
                    f"| {name} | {call.get('step_number')} | "
                    f"{call.get('attempt')} | {call.get('input')} | "
                    f"{call.get('output')} | {call.get('total')} | "
                    f"{call.get('model')} |"
                )
        lines.append("")
        lines.append("### Real-LLM publication IDs")
        lines.append("")
        lines.append(
            "| Scenario | Run | Job ID | Publication ID | SQLite rows for key | "
            "Duplicate logical publications |"
        )
        lines.append("| --- | ---: | --- | --- | ---: | ---: |")
        for name, scenario in real_llm["scenarios"].items():
            for row in scenario["publication_rows"]:
                lines.append(
                    f"| {row['scenario']} | {row['run_index']} | {row['job_id']} | "
                    f"{row['publication_id']} | {row['sqlite_rows_for_key']} | "
                    f"{row['duplicate_logical_publications']} |"
                )
        lines.append("")

    lines.append("## Verification")
    lines.append("")
    if errors:
        lines.append("Invariant checks failed:")
        lines.append("")
        for error in errors:
            lines.append(f"- {error}")
    else:
        lines.append(
            "All invariant checks passed: expected statuses, zero duplicate "
            "logical publications, at most one SQLite row per idempotency key, "
            "and publication IDs matching `pub-` + `sha256(idempotency_key)[:16]`."
        )
    lines.append("")
    path.write_text("\n".join(lines), encoding="utf-8")


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Regenerate summary tables and charts from raw results."
    )
    parser.add_argument(
        "--results-dir",
        default=str(DEFAULT_RESULTS_DIR),
        help="Directory containing raw result JSON files.",
    )
    parser.add_argument(
        "--charts-dir",
        default=str(DEFAULT_CHARTS_DIR),
        help="Directory for generated charts.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    results_dir = Path(args.results_dir)
    charts_dir = Path(args.charts_dir)
    charts_dir.mkdir(parents=True, exist_ok=True)
    simulated_payload = _load_json(results_dir / "recovery_experiments.json")
    if simulated_payload is None:
        print(f"Missing {results_dir / 'recovery_experiments.json'}")
        return 1
    real_llm_payload = _load_json(results_dir / "real_llm_experiments.json")
    simulated = summarize_simulated(simulated_payload)
    real_llm = summarize_real_llm(real_llm_payload) if real_llm_payload else None
    errors = verify(simulated, real_llm)
    summary = {
        "generated_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
        "method": {
            "percentile": "nearest-rank",
            "p50": 50,
            "p95": 95,
        },
        "simulated": simulated,
        "real_llm": real_llm,
        "verification": {
            "passed": not errors,
            "errors": errors,
        },
    }
    summary_path = results_dir / "summary.json"
    summary_path.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, default=str) + "\n",
        encoding="utf-8",
    )
    summary_md_path = results_dir / "summary.md"
    write_summary_md(simulated, real_llm, errors, summary_md_path)
    chart_paths = [
        plot_completion_time(simulated, charts_dir),
        plot_recovery_time(simulated, charts_dir),
        plot_repeated_calls(simulated, charts_dir),
        plot_duplicate_publications(simulated, charts_dir),
        plot_real_llm_tokens(real_llm, charts_dir),
    ]
    print(f"Wrote {summary_path}")
    print(f"Wrote {summary_md_path}")
    for chart_path in chart_paths:
        if chart_path is not None:
            print(f"Wrote {chart_path}")
    if errors:
        print("Invariant checks failed:")
        for error in errors:
            print(f"  - {error}")
        return 1
    print("All invariant checks passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
