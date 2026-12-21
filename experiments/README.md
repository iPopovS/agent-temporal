# Recovery experiments

Deterministic Temporal recovery experiments for `AgentJobWorkflow`. The
experiments use the existing Temporal server (`TEMPORAL_ADDRESS` or
`localhost:7233`) and a real simulator worker subprocess per scenario. They do
not call a real LLM or OpenViking; only the simulator `publish_report` wrapper
calls the real local `SqlitePublicationStore` so publication idempotency is
exercised for real.

## Run

From the repository root:

```bash
python experiments/recovery_experiments.py
```

or:

```bash
uv run python experiments/recovery_experiments.py
```

Options:

- `--runs N` - repeat every selected scenario `N` times (default `1`).
- `--scenario NAME` - run only the named scenario (repeatable).
- `--output-dir DIR` - result directory (default `experiments/results`).
- `--address HOST:PORT` - Temporal address (default `TEMPORAL_ADDRESS` or
  `localhost:7233`).
- `--timeout SECONDS` - per-scenario timeout (default `60`).

Outputs:

- `experiments/results/recovery_experiments.json`
- `experiments/results/recovery_experiments.csv`

## Real-LLM experiments

`experiments/real_llm_experiments.py` runs a real-LLM baseline and a real-LLM
recovery scenario (`llm_kill`) through the production `AgentJobWorkflow` and
Activities on a unique task queue. It uses the real OpenViking tools and the
model configured in `.env`, with temporary storage and trace directories. The
recovery scenario uses the existing test-only `decide_timeout_seconds` override
(default `20.0`) and a short sticky-queue timeout in the experiment worker;
production defaults are unchanged.

```bash
uv run python experiments/real_llm_experiments.py
```

Outputs:

- `experiments/results/real_llm_experiments.json`
- `experiments/results/real_llm_experiments.csv`

Token usage is captured from `AIMessage.usage_metadata` and logged in the
`decide_next_action` `activity_succeeded` structured log under
`details.llm_usage` (`input`, `output`, `total`, `model`). Monetary cost is not
computed because no pricing is documented for the configured router/model.

## Analysis

`experiments/analyze_results.py` reads the raw JSON results, verifies the
publication idempotency invariants, and regenerates the summary tables and
charts:

```bash
uv run python experiments/analyze_results.py
```

Outputs:

- `experiments/results/summary.json`
- `experiments/results/summary.md`
- `experiments/charts/*.png`

p50/p95 use the nearest-rank method on the available observations; `n` is
reported alongside every percentile. See `PART_1_REPORT.md` at the repository root for
the Part 1 experimental report.

## Scenarios

| Scenario | Kill point | Expected result |
| --- | --- | --- |
| `baseline` | None | `SUCCEEDED`; completion-time reference. |
| `between_steps_kill` | **Strict**: after `execute_tool` step 0 `ActivityTaskCompleted`, before `decide_next_action` step 1 `ActivityTaskScheduled`/`ActivityTaskStarted`. Verified from Workflow history. | `SUCCEEDED`; step 0 tool executed once; no Activity retries. |
| `next_activity_gated_kill` | **Gate-based**: `decide_next_action` step 1 has been scheduled and its simulator function has started and is blocked at a gate. | `SUCCEEDED`; step 0 tool not re-executed; `decide_next_action` step 1 attempt 2 succeeds. |
| `tool_kill` | During `execute_tool` step 0 attempt 1. | `SUCCEEDED`; tool attempt 2 succeeds. |
| `llm_kill` | During `decide_next_action` step 0 attempt 1. | `SUCCEEDED`; decision attempt 2 succeeds. |
| `lost_publish_ack` | After real publish, before acknowledgment (retryable error). | `SUCCEEDED`; one SQLite row; `duplicate=True` on retry. |
| `lost_publish_ack_kill` | After real publish, before acknowledgment (blocked, worker killed). | `SUCCEEDED`; one SQLite row; `duplicate=True` on retry. |
| `transient_retries` | None; `execute_tool` fails transiently on attempts 1-3. | `FAILED`; exactly 3 attempts; delays ~1s and ~2s; clear error cause. |
| `permanent_error` | None; `execute_tool` fails non-retryably on attempt 1. | `FAILED`; exactly 1 attempt; clear error cause. |

`next_activity_gated_kill` is **not** equivalent to `between_steps_kill`. In the
gate-based scenario the next Activity has been scheduled and its simulator
function is running and blocked. In the strict scenario the next Activity has
not been scheduled or started at the kill point.

Temporal may not record `ActivityTaskStarted` until an Activity completes or
heartbeats. For `next_activity_gated_kill`, the history at the kill point shows
`ActivityTaskScheduled` for the next Activity, and the simulator log's `gated`
entry is the evidence that the Activity function started and is blocked.

## Simulator config schema

The simulator Activities read `SIM_CONFIG` (JSON) and append one JSON line per
attempt to `SIM_LOG`. All sections are optional.

```json
{
  "decisions": [
    {
      "step": 0,
      "action": "CALL_TOOL",
      "tool_name": "keyword_search",
      "arguments": {"query": "ozempic"},
      "tool_call_id": "call-1"
    },
    {"step": 1, "action": "COMPLETE", "report": "The answer."}
  ],
  "tool_results": [
    {"step": 0, "tool_name": "keyword_search", "content": "result"}
  ],
  "delays": [
    {"activity": "execute_tool", "step": 0, "attempt": 1, "seconds": 30}
  ],
  "gates": [
    {
      "activity": "decide_next_action",
      "step": 1,
      "attempt": 1,
      "timeout_seconds": 30
    }
  ],
  "errors": [
    {
      "activity": "execute_tool",
      "step": 0,
      "attempts": [1, 2, 3],
      "kind": "transient",
      "type": "TransientError",
      "message": "transient tool failure"
    }
  ],
  "publish": {
    "lost_ack": "error",
    "lost_ack_attempts": [1],
    "block_seconds": 30
  },
  "workflow_task_pause": {
    "on": "tool_result",
    "tool_name": "keyword_search",
    "index": 1,
    "timeout_seconds": 30
  }
}
```

- `decisions` supports `CALL_TOOL`, `REQUEST_APPROVAL`, and `COMPLETE`, keyed by
  `step_number`.
- `errors.kind` is `transient` (retryable `ApplicationError`) or `permanent`
  (`ApplicationError(non_retryable=True)`).
- `publish.lost_ack` is `error` (raise a retryable `ApplicationError` after the
  real publish) or `block` (sleep after the real publish so the worker can be
  killed).
- `workflow_task_pause` is a test-only simulator-worker hook used by
  `between_steps_kill`. It pauses before processing the workflow task activation
  that resolves the configured `ToolResult`.

## Result fields

Each result in `recovery_experiments.json` includes:

- `scenario`, `status`, `error`, `steps_completed`, `report`, `publication`,
  `result`.
- `measurements`:
  - `completion_time_seconds`
  - `kill_to_restart_seconds`
  - `kill_completion_to_restart_seconds`
  - `restart_to_resumed_seconds`
  - `restart_to_completion_seconds`
  - `trigger_to_kill_seconds`
  - `repeated_llm_calls`, `repeated_tool_calls`, `repeated_publish_calls`
  - `duplicate_logical_publications`
  - `publication_duplicate_flag`
  - `llm_attempts_by_step`, `tool_attempts_by_step`, `publish_attempts`
  - `attempt_timestamps`
- `simulator_log` - raw per-attempt JSONL records.
- `sqlite_rows_total`, `sqlite_rows_for_key`.
- `worker_pids`, `worker_starts`.
- `trigger_entry`, `trigger_source`.
- `history_at_kill` - summarized Workflow history at the kill point for the two
  step-boundary scenarios.
- `kill_point`, `kill_landed_during`, `task_timeout_seconds`,
  `timeout_overrides`, `job`, `config`, `metadata`.
- `baseline_completion_time_seconds` and `completion_time_overhead_seconds`
  (added by the experiment script; overhead can be negative for early failures).

## Test-only controls and limitations

- `JobInput` has optional deterministic start-to-close timeout overrides
  (`decide_timeout_seconds`, `tool_timeout_seconds`,
  `storage_timeout_seconds`). `None` keeps the production defaults in
  `workflows.py`.
- The simulator worker (`openviking_agent.temporal.sim_worker`) is test-only. It
  wraps `temporalio.worker._workflow._WorkflowWorker._handle_activation`
  (pinned to `temporalio 1.38.0`) for the strict between-steps pause and uses a
  short `sticky_queue_schedule_to_start_timeout` to avoid the default 10s
  sticky-queue fallback wait after a killed worker. Production `worker.py` and
  Workflow behavior are unchanged.
- The strict scenario sets `task_timeout=2s` on `start_workflow` so the pending
  workflow task retries quickly after the kill.
- Repeated physical LLM/tool calls are possible after worker loss; the
  experiments measure them. Exactly-once is claimed only for the logical
  publication per `(job_id, publish:final)` idempotency key, demonstrated by the
  SQLite row count and `duplicate=True` on retry.
- No real LLM or OpenViking is used in these failure experiments.


