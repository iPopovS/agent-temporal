# openviking-agent

Agentic RAG over the OpenViking document corpus (MultiHopRAG), built with
LangGraph.

## Setup

`.env` in the repo root:

```
OPENVIKING_URL=http://localhost:1933
OPENVIKING_API_KEY=

LLM_URL={BASE_URL}
LLM_API_KEY={API_KEY}
MODEL={MODEL}
```

## Run

```bash
uv run openviking-agent "Who is the individual associated with the cryptocurrency industry facing a criminal trial?"
```

The answer goes to **stdout**. The run trace goes to **stderr** and to
`traces/trace-YYYYmmdd-HHMMSS.txt` (change the location with `--trace-dir`); it
records the request, every tool call with its arguments, every tool result and
the final answer.

## Tools

| Tool | Source | Purpose |
| --- | --- | --- |
| `keyword_search` | `openviking_agent.keyword_search` | client-side BM25 recall over the corpus |
| `viking_grep` | `langchain_openviking` | regex/literal search inside a document or subtree |
| `browse` | `openviking_agent.viking_tools` | compact listing of a folder's children |
| `read_summary` | `tools.py` (wrapped) | L0 abstract / L1 overview of a document or folder |
| `read_file` | `openviking_agent.viking_tools` | read a document's text, paged by line |

Keyword search is also available standalone:

```bash
python -m openviking_agent.keyword_search "ozempic stomach paralysis" -k 5
```

## Temporal structured logs and traces

The Temporal worker and starter emit JSON-line structured logs to stderr. Each
record has a stable schema: `timestamp`, `level`, `event`, `message`, `job_id`,
`tenant_id`, `workflow_id`, `workflow_run_id`, `workflow_type`, `step_number`,
`activity_name`, `activity_id`, `attempt`, `tool_name`, `event_id`,
`event_type`, `approval_id`, `decision`, `accepted`, `reason`, `status`,
`outcome`, `publication_id`, `duplicate`, `error`, and `details`.

The worker also writes one JSONL trace per job to
`traces/temporal/{job_id}.jsonl` (override the base directory with
`TEMPORAL_TRACE_DIR`). The starter writes to the same location when
`TEMPORAL_TRACE_DIR` is set.

Mapping to the CLI text trace (`traces/trace-*.txt`):

| CLI trace | Temporal structured log |
| --- | --- |
| `[request]` | `workflow_started` (`details.question_length`) |
| `[step N \| agent]` | `decision_action` (`step_number`, `decision`) |
| `[step N \| call <tool>]` | `tool_step_started` (`step_number`, `tool_name`, `details.arguments`) |
| `[step N \| result <tool>]` | `tool_step_finished` (`step_number`, `tool_name`, `details.result_preview`) |
| `[answer]` | `workflow_finished` (`outcome`, `details.report_uri`) |

Workflow logs use `workflow.logger`, which is replay-aware and skips records
during history replay. Activity logs use `activity.logger`; retries are
distinguished by `attempt`. Sensitive keys (API keys, tokens, secrets,
passwords) are redacted and large values are truncated to 500 characters.

## Temporal recovery experiments

Deterministic recovery experiments live in `experiments/` and use the existing
Temporal server (`TEMPORAL_ADDRESS` or `localhost:7233`). They never call a real
LLM or OpenViking; only the simulator `publish_report` wrapper touches the real
local `SqlitePublicationStore` so publication idempotency is exercised for real.

Run from the repository root:

```bash
python experiments/recovery_experiments.py
```

or with `uv`:

```bash
uv run python experiments/recovery_experiments.py
```

Useful options: `--runs N`, `--scenario NAME` (repeatable), `--output-dir DIR`,
`--address HOST:PORT`, `--timeout SECONDS`.

Scenarios:

| Scenario | What it exercises |
| --- | --- |
| `baseline` | No failure; completion-time reference. |
| `between_steps_kill` | **Strict between-steps termination**: the worker is killed after the previous Activity's `ActivityTaskCompleted` event and before the next Activity's `ActivityTaskScheduled`/`ActivityTaskStarted` events. Verified from Workflow history at the kill point. |
| `next_activity_gated_kill` | **Gate-based termination**: the next Activity has been scheduled and its simulator function has started and is blocked at a gate. This is **not** equivalent to the strict between-steps scenario. |
| `tool_kill` | Worker killed during `execute_tool` attempt 1; retried as attempt 2. |
| `llm_kill` | Worker killed during `decide_next_action` attempt 1; retried as attempt 2. |
| `lost_publish_ack` | Real publish succeeds, then a retryable lost-ack error; retry returns `duplicate=True`. |
| `lost_publish_ack_kill` | Real publish succeeds, then blocks; worker killed; retry returns `duplicate=True`. |
| `transient_retries` | Three attempts with ~1s and ~2s delays, final `FAILED` with the Activity error cause. |
| `permanent_error` | One attempt, final `FAILED` with the Activity error cause. |

Raw measurements are written to:

- `experiments/results/recovery_experiments.json`
- `experiments/results/recovery_experiments.csv`

The JSON includes the simulator per-attempt log, attempt timestamps, recovery
times (`kill_to_restart_seconds`, `restart_to_resumed_seconds`,
`restart_to_completion_seconds`), completion time with/without failure,
repeated LLM/tool/publish calls, duplicate logical publications, SQLite row
counts, worker PIDs, and `history_at_kill` for the two step-boundary scenarios.

### Test-only experiment controls

- `JobInput` has optional deterministic start-to-close timeout overrides
  (`decide_timeout_seconds`, `tool_timeout_seconds`,
  `storage_timeout_seconds`). `None` keeps the production defaults in
  `workflows.py`; the experiments use short overrides to stay fast.
- The simulator worker (`openviking_agent.temporal.sim_worker`) is test-only.
  For `between_steps_kill` it wraps
  `temporalio.worker._workflow._WorkflowWorker._handle_activation` (pinned to
  `temporalio 1.38.0`) to pause before processing the workflow task activation
  that resolves the previous Activity result. The harness verifies history and
  kills the worker while the next Activity has not been scheduled or started.
- The strict scenario sets `task_timeout=2s` on `start_workflow` so the pending
  workflow task retries quickly after the kill. The simulator worker also uses a
  short `sticky_queue_schedule_to_start_timeout` to avoid the default 10s
  sticky-queue fallback wait after a killed worker. Production `worker.py` and
  Workflow behavior are unchanged.

See `experiments/README.md` for the simulator config schema and result fields.


