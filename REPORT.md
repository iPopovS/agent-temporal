# Part 1 Experimental Report: Durable Agent Jobs on Temporal

This report covers **Part 1** of the assignment: an agent that survives a
restart, with persisted progress, bounded retries, and idempotent side effects.
It reports actual measurements from the deterministic simulator experiments and
separate real-LLM experiments. Part 2 (event-driven lifecycle, cancellation,
deadlines/races) and Part 3 (backpressure and fair scheduling) are **not
implemented**; the report states the current rules and limitations.

## 1. Environment

| Item | Value |
| --- | --- |
| OS | `Windows-10-10.0.19045-SP0` (Windows 10, x64) |
| Python | `3.12.10` (`.python-version` = `3.12`) |
| Package manager | `uv 0.13.7` |
| Temporal CLI | `1.10.2` |
| Temporal Server | `1.32.3` (local dev server, SQLite persistence) |
| Temporal Web UI | `2.56.4` |
| Temporal image pin | `temporalio/admin-tools:1.32.3` in `docker-compose.yml` |
| Model | `qwen/qwen3.5-flash-02-23` via the OpenAI-compatible endpoint in `.env` (no secrets recorded) |
| OpenViking | local service at `http://localhost:1933` (from `.env`); corpus in `data/` (gitignored) |

Dependency versions from `uv.lock` (exact pins; `pyproject.toml` uses ranges):

| Package | Version | Package | Version |
| --- | --- | --- | --- |
| `temporalio` | `1.38.0` | `temporalio-langgraph` | `1.0.0` |
| `langchain-core` | `1.8.5` | `langchain-openai` | `1.8.5` |
| `langchain-openviking` | `0.2.0` | `langgraph` | `1.2.25` |
| `openai` | `3.62.2` | `openviking-sdk` | `0.1.22` |
| `pydantic` | `2.14.4` | `pydantic-settings` | `2.16.3` |
| `python-dotenv` | `1.2.4` | `rank-bm25` | `0.2.2` |
| `asyncpg` | `0.32.0` | `fastapi` | `0.168.3` |
| `httpx` | `0.29.0` | `uvicorn` | `0.58.0` |
| `matplotlib` | `3.11.2` | `pandas` | `3.1.2` |
| `pytest` | `9.2.0` | `pytest-asyncio` | `1.5.0` |
| `ruff` | `0.17.6` | | |

## 2. Experimental setup

### 2.1 Simulated recovery experiments

- Command: `uv run python experiments/recovery_experiments.py --runs 5`
- 9 scenarios × 5 runs = **45 runs**.
- Deterministic simulator worker (`openviking_agent.temporal.sim_worker` and
  `simulators.py`); no real LLM or OpenViking is called. Only the simulator
  `publish_report` wrapper calls the real local `SqlitePublicationStore`, so
  publication idempotency is exercised for real.
- Raw results: `experiments/results/recovery_experiments.json` and
  `experiments/results/recovery_experiments.csv`.
- The experiment script rebuilds scenarios per run so every job gets a fresh
  deadline and unique job id. This is an experiment-script fix only; Workflow
  and Activity behavior are unchanged.

### 2.2 Real-LLM experiments

- Command: `uv run python experiments/real_llm_experiments.py`
- 1 baseline run + 1 recovery run (`llm_kill`).
- A real worker subprocess (`experiments/real_llm_worker.py`) registers the
  production `AgentJobWorkflow` and the five production Activities on a unique
  task queue. The run uses the real OpenViking tools and the real model, with
  temporary `REPORTS_DIR`, `PUBLICATIONS_DB`, `PUBLICATIONS_DIR`, and
  `TEMPORAL_TRACE_DIR` so it does not pollute `reports/` or `traces/`.
- Baseline uses production timeout defaults (`decide_timeout_seconds=None`).
  The recovery scenario uses the existing test-only
  `decide_timeout_seconds=20.0` override and a short sticky-queue timeout in
  the experiment worker; production `worker.py` and Workflow defaults are
  unchanged.
- Raw results: `experiments/results/real_llm_experiments.json` and
  `experiments/results/real_llm_experiments.csv`.

### 2.3 Analysis and percentile method

- Command: `uv run python experiments/analyze_results.py`
- Reads the raw JSON files, verifies the publication idempotency invariants,
  and writes `experiments/results/summary.json`,
  `experiments/results/summary.md`, and charts under `experiments/charts/`.
- **p50/p95 use the nearest-rank method** on the available observations; the
  number of observations `n` is reported alongside every percentile. With
  `n=5`, p95 is the maximum observation.
- Real-LLM and simulated results are reported in separate sections and are not
  mixed.

## 3. Simulated recovery experiments

### 3.1 Scenarios and observed outcomes

| Scenario | Kill point / fault | Expected behavior | Observed (n=5) |
| --- | --- | --- | --- |
| `baseline` | None | `SUCCEEDED`; completion-time reference. | `SUCCEEDED=5` |
| `between_steps_kill` | **Strict**: after `execute_tool` step 0 `ActivityTaskCompleted`, before `decide_next_action` step 1 `ActivityTaskScheduled`/`ActivityTaskStarted`; verified from Workflow history. | `SUCCEEDED`; step 0 tool executed once; no Activity retries. | `SUCCEEDED=5`; 0 repeated calls |
| `next_activity_gated_kill` | **Gate-based**: `decide_next_action` step 1 has started and is blocked at a simulator gate. Not equivalent to the strict scenario. | `SUCCEEDED`; step 0 tool not re-executed; `decide_next_action` step 1 attempt 2 succeeds. | `SUCCEEDED=5`; 1 repeated LLM call |
| `tool_kill` | During `execute_tool` step 0 attempt 1. | `SUCCEEDED`; tool attempt 2 succeeds. | `SUCCEEDED=5`; 1 repeated tool call |
| `llm_kill` | During `decide_next_action` step 0 attempt 1. | `SUCCEEDED`; decision attempt 2 succeeds. | `SUCCEEDED=5`; 1 repeated LLM call |
| `lost_publish_ack` | Real publish succeeds, then a retryable lost-ack error. | `SUCCEEDED`; one SQLite row; `duplicate=True` on retry. | `SUCCEEDED=5`; 1 repeated publish call; 1 row; `duplicate=True` |
| `lost_publish_ack_kill` | Real publish succeeds, then blocks; worker killed. | `SUCCEEDED`; one SQLite row; `duplicate=True` on retry. | `SUCCEEDED=5`; 1 repeated publish call; 1 row; `duplicate=True` |
| `transient_retries` | `execute_tool` fails transiently on attempts 1-3. | `FAILED`; exactly 3 attempts; delays ~1s and ~2s; clear error cause. | `FAILED=5`; 2 repeated tool calls |
| `permanent_error` | `execute_tool` fails non-retryably on attempt 1. | `FAILED`; exactly 1 attempt; clear error cause. | `FAILED=5`; 0 repeated calls |

### 3.2 Completion time with and without failure

| Scenario | n | Statuses | Completion p50 (s) | Completion p95 (s) | Mean (s) | Min (s) | Max (s) | Overhead p50 (s) | Overhead p95 (s) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| baseline | 5 | SUCCEEDED=5 | 0.141 | 0.172 | 0.147 | 0.141 | 0.172 | 0.000 | 0.000 |
| between_steps_kill | 5 | SUCCEEDED=5 | 2.343 | 2.500 | 2.344 | 2.219 | 2.500 | 2.171 | 2.359 |
| next_activity_gated_kill | 5 | SUCCEEDED=5 | 4.172 | 4.172 | 4.163 | 4.141 | 4.172 | 4.015 | 4.031 |
| tool_kill | 5 | SUCCEEDED=5 | 4.172 | 4.172 | 4.169 | 4.156 | 4.172 | 4.030 | 4.031 |
| llm_kill | 5 | SUCCEEDED=5 | 4.156 | 4.172 | 4.162 | 4.156 | 4.172 | 4.015 | 4.031 |
| lost_publish_ack | 5 | SUCCEEDED=5 | 1.125 | 1.141 | 1.131 | 1.125 | 1.141 | 0.984 | 1.000 |
| lost_publish_ack_kill | 5 | SUCCEEDED=5 | 4.109 | 4.141 | 4.112 | 4.093 | 4.141 | 3.968 | 4.000 |
| transient_retries | 5 | FAILED=5 | 3.078 | 3.094 | 3.081 | 3.078 | 3.094 | 2.937 | 2.953 |
| permanent_error | 5 | FAILED=5 | 0.062 | 0.063 | 0.059 | 0.047 | 0.063 | -0.079 | -0.078 |

`completion_time_overhead_seconds` is computed per run relative to the baseline
run in the same run index. It can be negative for early failures
(`permanent_error` fails faster than the baseline completes).

### 3.3 Recovery time after worker restart

| Scenario | n | kill→restart p50 (s) | kill→restart p95 (s) | restart→resumed p50 (s) | restart→resumed p95 (s) | restart→completion p50 (s) | restart→completion p95 (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| between_steps_kill | 5 | 2.093 | 2.297 | 0.032 | 0.047 | 0.125 | 0.140 |
| next_activity_gated_kill | 5 | 2.063 | 2.125 | 0.922 | 0.969 | 2.016 | 2.078 |
| tool_kill | 5 | 2.078 | 2.219 | 0.906 | 0.953 | 2.031 | 2.078 |
| llm_kill | 5 | 2.046 | 2.094 | 0.922 | 0.953 | 2.047 | 2.078 |
| lost_publish_ack_kill | 5 | 2.078 | 2.750 | 0.860 | 0.921 | 1.906 | 1.968 |

Scenarios without a worker kill (`baseline`, `lost_publish_ack`,
`transient_retries`, `permanent_error`) have no recovery-time observations.

### 3.4 Repeated LLM and tool calls

| Scenario | n | Repeated LLM mean | Repeated LLM max | Repeated tool mean | Repeated tool max | Repeated publish mean | Repeated publish max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| baseline | 5 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 |
| between_steps_kill | 5 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 |
| next_activity_gated_kill | 5 | 1.000 | 1.000 | 0.000 | 0.000 | 0.000 | 0.000 |
| tool_kill | 5 | 0.000 | 0.000 | 1.000 | 1.000 | 0.000 | 0.000 |
| llm_kill | 5 | 1.000 | 1.000 | 0.000 | 0.000 | 0.000 | 0.000 |
| lost_publish_ack | 5 | 0.000 | 0.000 | 0.000 | 0.000 | 1.000 | 1.000 |
| lost_publish_ack_kill | 5 | 0.000 | 0.000 | 0.000 | 0.000 | 1.000 | 1.000 |
| transient_retries | 5 | 0.000 | 0.000 | 2.000 | 2.000 | 0.000 | 0.000 |
| permanent_error | 5 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 |

These are **repeated physical computations/attempts**, not duplicate logical
side effects. `transient_retries` repeats the tool call twice because attempts
1-3 all fail transiently; `tool_kill` repeats the tool call once because
attempt 1 was killed; `llm_kill` and `next_activity_gated_kill` repeat one LLM
call because attempt 1 was killed; `lost_publish_ack` and
`lost_publish_ack_kill` repeat the publish Activity once because the
acknowledgment was lost; `between_steps_kill` repeats nothing because the
completed tool result is already in Workflow history.

### 3.5 Duplicate logical publications

| Scenario | n | SQLite rows for key (values) | Duplicate logical publications (total) | Publication IDs | Expected IDs ok | Duplicate flags |
| --- | ---: | --- | ---: | ---: | --- | --- |
| baseline | 5 | 1, 1, 1, 1, 1 | 0 | 5 | True | False, False, False, False, False |
| between_steps_kill | 5 | 1, 1, 1, 1, 1 | 0 | 5 | True | False, False, False, False, False |
| next_activity_gated_kill | 5 | 1, 1, 1, 1, 1 | 0 | 5 | True | False, False, False, False, False |
| tool_kill | 5 | 1, 1, 1, 1, 1 | 0 | 5 | True | False, False, False, False, False |
| llm_kill | 5 | 1, 1, 1, 1, 1 | 0 | 5 | True | False, False, False, False, False |
| lost_publish_ack | 5 | 1, 1, 1, 1, 1 | 0 | 5 | True | True, True, True, True, True |
| lost_publish_ack_kill | 5 | 1, 1, 1, 1, 1 | 0 | 5 | True | True, True, True, True, True |
| transient_retries | 5 | 0, 0, 0, 0, 0 | 0 | 0 | True | n/a |
| permanent_error | 5 | 0, 0, 0, 0, 0 | 0 | 0 | True | n/a |

Verification summary:

- **35 publishing runs** (7 scenarios × 5 runs) each have exactly **1 SQLite row**
  for the `(job_id, publish:final)` idempotency key and **0 duplicate logical
  publications**.
- Every publication ID matches `pub-` + `sha256(idempotency_key)[:16]`.
- The two lost-ack scenarios returned `duplicate=True` on the retry while still
  leaving exactly one row.
- The two terminal-failure scenarios (`transient_retries`, `permanent_error`)
  published nothing (0 rows).

Publication IDs by scenario (5 runs each; the full per-run table with job IDs
is in `experiments/results/summary.md`):

| Scenario | Publication IDs |
| --- | --- |
| baseline | `pub-35532cf60d5a8b9b`, `pub-d6f22ad79e9b0f94`, `pub-7f4e35bd46bea371`, `pub-7269e58a46fff5fb`, `pub-e887f062b45bab39` |
| between_steps_kill | `pub-5e1abb7e7526970a`, `pub-f363e9e5fe423e89`, `pub-49d7ce18cc1a0ac7`, `pub-1ba62afcbfaacba9`, `pub-4819f2c5dee90197` |
| next_activity_gated_kill | `pub-9e21ec815a91946b`, `pub-41eb8d08808e53a3`, `pub-9a57b3832dc4ace5`, `pub-2f0589fd90e2e7bb`, `pub-7ade199bdf8f4466` |
| tool_kill | `pub-3cf69acb510bebb9`, `pub-12b83ab730000d13`, `pub-ee7e05b06b71baec`, `pub-295d179ff3b7d389`, `pub-e45e833e78fc0218` |
| llm_kill | `pub-f8af82fc142fa5eb`, `pub-95c39872c65b4a82`, `pub-d348accd14dc8384`, `pub-0470ebc09210984c`, `pub-3f7236d5366633d9` |
| lost_publish_ack | `pub-e21f29a772b4d2d9`, `pub-6d88b5205cf165c3`, `pub-3871544bbad87e2b`, `pub-0037cef3ef2464a5`, `pub-780f6e4d4fb6ea21` |
| lost_publish_ack_kill | `pub-33bef6b025506e1b`, `pub-026979d15c5f5c67`, `pub-93720ee05f9d642c`, `pub-7133301b48565693`, `pub-5d4b62c73ac4fd09` |

### 3.6 Charts

![Simulated completion time by scenario](experiments/charts/completion_time_by_scenario.png)

![Recovery time components](experiments/charts/recovery_time_components.png)

![Repeated physical calls by scenario](experiments/charts/repeated_calls_by_scenario.png)

![Publication idempotency by scenario](experiments/charts/duplicate_publications.png)

### 3.7 Explanation and limitations

- The baseline completes in ~0.14s. Failure scenarios add ~2.2-4.2s, dominated
  by the worker restart (~2.0-2.2s) and the 2s Activity start-to-close timeout
  used by the simulator jobs for in-flight Activities.
- `between_steps_kill` resumes almost immediately after restart
  (restart→resumed p50 0.032s, restart→completion p50 0.125s) and repeats no
  calls: the completed tool result is in Workflow history, and the next
  Activity is scheduled on replay. The history validator confirms the next
  Activity was not scheduled or started at the kill point.
- `next_activity_gated_kill`, `tool_kill`, and `llm_kill` repeat the in-flight
  Activity once (attempt 2) and take ~2s after restart to resume because the
  Activity start-to-close timeout is 2s. `next_activity_gated_kill` is
  gate-based and is **not** equivalent to the strict between-steps scenario.
- `lost_publish_ack` retries the publish Activity once and returns
  `duplicate=True`; `lost_publish_ack_kill` repeats the publish Activity once
  after restart and returns `duplicate=True`. Both leave exactly one SQLite row.
- `transient_retries` fails after exactly 3 attempts with ~1s and ~2s delays;
  `permanent_error` fails after exactly 1 attempt. Both reach `FAILED` with a
  clear error cause.
- Simulated experiments do not call a real LLM, so token usage and monetary
  cost are **not applicable**; repeated LLM calls are counted as physical
  attempts.
- Limitations: deterministic simulators; short timeout overrides (2s) to keep
  the experiments fast; the strict between-steps scenario uses a test-only
  workflow-task pause hook pinned to `temporalio 1.38.0`; no real LLM or
  OpenViking is used in these runs.

## 4. Real-LLM experiments

### 4.1 Setup

- Model: `qwen/qwen3.5-flash-02-23` via the OpenAI-compatible endpoint in
  `.env` (no secrets recorded).
- Question: "Who is the individual associated with the cryptocurrency industry
  facing a criminal trial?"
- Real OpenViking tools (`keyword_search`, `read_summary`, etc.) and the real
  production Activities; unique task queue; temporary storage and trace
  directories.
- Baseline uses production timeout defaults (`decide_timeout_seconds=None`).
  The recovery scenario uses the existing test-only
  `decide_timeout_seconds=20.0` override and a short sticky-queue timeout in
  the experiment worker; production `worker.py` and Workflow defaults are
  unchanged.
- Token usage is captured from `AIMessage.usage_metadata` (populated by
  `langchain-openai` from the provider `usage` field) and logged in the
  `decide_next_action` `activity_succeeded` structured log under
  `details.llm_usage` (`input`, `output`, `total`, `model`). The keys avoid the
  logging redactor's `token` pattern.

### 4.2 Real-LLM job results

| Scenario | n | Status | Answer | Duration (s) | LLM attempts | LLM completed | Repeated LLM | Tool attempts | Publish attempts | SQLite rows | Duplicate logical pubs | Publication ID |
| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| baseline | 1 | SUCCEEDED | Sam Bankman-Fried | 11.281 | 3 | 3 | 0 | 2 | 1 | 1 | 0 | `pub-3a13596fd06636f3` |
| llm_kill | 1 | SUCCEEDED | Sam Bankman-Fried | 31.125 | 4 | 3 | 1 | 2 | 1 | 1 | 0 | `pub-ee160f8859a099d0` |

### 4.3 Real-LLM tokens and recovery

| Scenario | Input tokens | Output tokens | Total tokens | Additional LLM calls due to recovery | Observed additional tokens due to recovery | kill→restart (s) | restart→resumed (s) | restart→completion (s) | Decide timeout (s) | Attempt 1 usage observable |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| baseline | 7928 | 105 | 8033 | 0 | 0 | n/a | n/a | n/a | n/a | None |
| llm_kill | 7928 | 105 | 8033 | 1 | 1704 | 2.203 | 18.770 | 28.859 | 20.000 | False |

### 4.4 Real-LLM token usage by observed call

| Scenario | Step | Attempt | Input tokens | Output tokens | Total tokens | Model |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| baseline | 0 | 1 | 1663 | 41 | 1704 | `qwen/qwen3.5-flash-02-23` |
| baseline | 1 | 1 | 3079 | 59 | 3138 | `qwen/qwen3.5-flash-02-23` |
| baseline | 2 | 1 | 3186 | 5 | 3191 | `qwen/qwen3.5-flash-02-23` |
| llm_kill | 0 | 2 | 1663 | 41 | 1704 | `qwen/qwen3.5-flash-02-23` |
| llm_kill | 1 | 1 | 3079 | 59 | 3138 | `qwen/qwen3.5-flash-02-23` |
| llm_kill | 2 | 1 | 3186 | 5 | 3191 | `qwen/qwen3.5-flash-02-23` |

### 4.5 Real-LLM publication IDs

| Scenario | Run | Job ID | Publication ID | SQLite rows for key | Duplicate logical publications |
| --- | ---: | --- | --- | ---: | ---: |
| baseline | 0 | `job-real-0e958870-1822-4976-be94-0a3d6d2ba441` | `pub-3a13596fd06636f3` | 1 | 0 |
| llm_kill | 0 | `job-real-fa8afc1f-4dc1-4ef0-8d2b-55388c06993f` | `pub-ee160f8859a099d0` | 1 | 0 |

### 4.6 Chart

![Real-LLM token usage per observed call](experiments/charts/real_llm_tokens.png)

### 4.7 Explanation and limitations

- The baseline completed in 11.281s with 3 LLM calls, 2 tool calls, and 1
  publication. The answer was "Sam Bankman-Fried". Token usage was available
  for all 3 calls: 7928 input, 105 output, 8033 total.
- The recovery scenario killed the worker during `decide_next_action` step 0
  attempt 1 (after `activity_started`, before `activity_succeeded`). The
  restarted worker resumed attempt 2 after the 20s `decide_timeout_seconds`
  override expired. The job completed in 31.125s with 4 LLM attempts (3
  completed), 1 repeated LLM call, 2 tool calls, and 1 publication. The answer
  was again "Sam Bankman-Fried".
- The observed token totals for the recovery run are identical to the baseline
  (8033) because attempt 1 was killed before `activity_succeeded`; its
  provider-side outcome and token usage are **unobservable**. The observed
  additional tokens due to recovery are the 1704 tokens of the repeated step 0
  attempt 2 call. The true provider-side token consumption may be higher if
  attempt 1 reached the provider and was billed.
- Monetary cost is **unavailable**: no pricing is documented for the configured
  router/model, and no pricing is invented.
- The recovery time is dominated by the 20s `decide_timeout_seconds` override:
  the worker was killed during the LLM call, and Temporal detected the lost
  Activity via the start-to-close timeout. The Activities do not heartbeat; in
  production the default `DECIDE_TIMEOUT` is 120s, so detection would be slower
  unless heartbeats or a shorter timeout are configured. The experiment worker
  uses a short sticky-queue timeout (1s) to avoid the default 10s sticky
  fallback; production `worker.py` keeps the default.
- The real-LLM recovery demonstrates at-least-once Activity execution and a
  repeated physical LLM call; it does **not** claim exactly-once for LLM calls.
  The publication is still exactly one logical publication per idempotency key
  (1 SQLite row, 0 duplicates).
- Limitations: one baseline and one recovery run; provider-side uncertainty for
  the killed attempt; no pricing; real-LLM results are separate from simulated
  results.

## 5. Answers to the assignment report questions

### 5.1 Where is job state stored?

- **Workflow state** (`JobState`: `agent_state`, `completed_steps`,
  `approval_id`, `draft_*`, `report_*`, `publication`, `processed_event_ids`)
  is stored in **Temporal's Workflow event history** and reconstructed by
  deterministic replay. There is **no separate external Workflow-state
  database**.
- **Drafts and final reports**: `reports/<tenant>/<job>/drafts/<draft_id>.md`
  and `reports/<tenant>/<job>/final.md`, written atomically (temp file +
  `os.replace`). Override the root with `REPORTS_DIR`.
- **Publications**: `reports/publications.db` (SQLite table `publications`,
  primary key `idempotency_key`) and
  `reports/publications/pub-<sha256[:16]>.json`. Override with
  `PUBLICATIONS_DB` and `PUBLICATIONS_DIR`.
- **Job registry**: `reports/jobs.db` (SQLite table `jobs`, unique
  `(tenant_id, idempotency_key)`, `job_id` UNIQUE). Override with `JOBS_DB` or
  `REPORTS_DIR`.
- **Structured logs / traces**: stderr JSON lines and
  `traces/temporal/<job_id>.jsonl` (override `TEMPORAL_TRACE_DIR`).

### 5.2 What happens if a failure occurs between a state update and publication of the next event?

In Temporal, the Workflow's state is not persisted separately; a Workflow task
commits all new events (including `ActivityTaskScheduled`, `TimerStarted`,
`WorkflowExecutionCompleted`, etc.) atomically to the event history. If the
worker dies before the Workflow task completes, the task is retried/replayed
from history; no partial state update is committed. If the failure occurs after
an Activity's external side effect but before the Activity result is recorded
in history, Temporal retries the Activity (at-least-once). The publication
store's `idempotency_key` primary key ensures the retry returns the existing
publication (`duplicate=True`) instead of creating a second logical
publication. For external approval events, `submit_event` is a Workflow Update;
the accepted event is recorded in history, and a retry with the same `event_id`
is rejected as `duplicate_event`. If the failure occurs between a Workflow state
update and scheduling the next Activity, the Workflow task either commits both
or neither; on replay, the Workflow deterministically re-executes and schedules
the next Activity.

### 5.3 Which operations may be repeated, and how do you limit the consequences of retries?

- `decide_next_action` (LLM), `execute_tool` (tool), `save_draft`,
  `save_final_report`, and `publish_report` may be repeated physically after
  worker loss or transient errors.
- Retry policies: `decide_next_action`/`execute_tool`/`save_draft`/
  `save_final_report` max **3 attempts**; `publish_report` max **5 attempts**;
  `initial_interval=1s`, `backoff_coefficient=2.0`, `maximum_interval=15s`;
  non-retryable error types (`InvalidInput`, `PermissionDenied`,
  `ConfigurationError` for decide; `InvalidInput`, `PermissionDenied` for tool)
  fail fast.
- Timeouts: `DECIDE_TIMEOUT=120s`, `TOOL_TIMEOUT=30s`, `STORAGE_TIMEOUT=30s`;
  schedule-to-close 5m/2m; `_call_activity` caps start-to-close by the remaining
  deadline.
- Consequences are limited by: the idempotent publication store (primary key),
  atomic file writes (temp + `os.replace`), the job registry unique constraint,
  event dedup by `event_id`, the step limit (`max_steps`), the deadline, and the
  fact that completed Activity results are stored in history and not
  re-executed after a worker restart (unless the Activity was in flight and its
  result was not recorded). Repeated LLM/tool calls are possible and measured;
  there is no exactly-once claim for them.

### 5.4 How do you resolve races between cancellation, deadline expiry, and completion?

**Part 2 is not implemented**: there is no application-level cancellation
operation, no `CANCELLED` transition, and no explicit race-resolution rule
between cancellation, deadline expiry, and completion.

The current rule is:

- The Workflow checks the deadline before starting, at the top of each loop
  iteration, before each Activity, and during the approval wait. If the deadline
  has expired, it finishes `TIMED_OUT` with `error="deadline_expired"` (including
  when an Activity fails after the deadline and when the approval wait times
  out).
- `submit_event` validates events in order: not initialized, duplicate
  `event_id`, `job_id` mismatch, terminal status, not `WAITING_EVENT`,
  unsupported event type, `approval_id` mismatch, invalid decision. The first
  valid event sets the approval result; later events are rejected as duplicate
  or not waiting. A terminal status is never changed by `submit_event` (it
  rejects events when `state.status in TERMINAL_STATUSES`).
- Temporal-level cancellation (`temporal workflow cancel`) records
  `WorkflowExecutionCancelRequested` and stops the Workflow, but does not set
  the application `CANCELLED` status or run compensation.

### 5.5 What ensures fairness, and what happens during sustained overload?

**Part 3 is not implemented.** There are no concurrency limits, queue limits,
per-tenant quotas, fair scheduling, or priority enforcement. `priority` is
recorded in `JobInput` and the job registry but is not used for scheduling.
Temporal's task queue provides delivery and retry semantics, but no per-tenant
fairness. During sustained overload, jobs queue in Temporal and may wait; there
is no admission control or fairness guarantee.

### 5.6 Which guarantees come from Temporal vs application code?

| Guarantee | Provided by |
| --- | --- |
| Durable Workflow event history and deterministic replay | Temporal |
| Automatic Workflow resumption after worker restart | Temporal |
| At-least-once Activity execution with retries/timeouts | Temporal (enforcing the configured policy) |
| Durable timers (`workflow.wait_condition`) | Temporal |
| Workflow Updates (`submit_event`) and Queries (`get_state`) | Temporal |
| Task queue delivery and Workflow task atomicity | Temporal |
| Retry policy values and transient/permanent error classification | Application code (`workflows.py`, `activities.py`) |
| Idempotent publication store (SQLite primary key) | Application code (`storage.py`) |
| Atomic file writes for drafts/final reports | Application code (`storage.py`) |
| Job registry idempotency (unique `(tenant_id, idempotency_key)`) | Application code (`job_registry.py`) |
| Event dedup by `event_id` and `approval_id` correlation | Application code (`workflows.py`) |
| Deadline and step-limit checks | Application code (`workflows.py`) |
| Structured logging and token usage capture | Application code (`logging.py`, `activities.py`) |

## 6. Guarantees achieved and non-claims

- **At-least-once Activity execution.** Temporal may re-execute an Activity
  after worker loss or transient failure. The experiments demonstrate repeated
  physical LLM/tool/publish calls.
- **Repeated physical LLM/tool calls are possible.** `llm_kill` and
  `next_activity_gated_kill` repeat one LLM call; `tool_kill` repeats one tool
  call; `transient_retries` repeats a tool call twice; `lost_publish_ack` and
  `lost_publish_ack_kill` repeat the publish Activity once. The real-LLM
  recovery repeats one LLM call.
- **Exactly one logical publication per `(job_id, publish:final)` idempotency
  key.** Demonstrated by 35 simulated publishing runs and 2 real-LLM runs, each
  with 1 SQLite row for the key, 0 duplicate logical publications, and
  publication IDs matching `pub-` + `sha256(idempotency_key)[:16]`; the lost-ack
  scenarios returned `duplicate=True` on retry.
- **No exactly-once claim beyond the demonstrated publication boundary.** There
  is no exactly-once claim for LLM calls, tool calls, or physical storage
  writes. The real-LLM recovery's attempt 1 provider-side outcome is uncertain
  and its token usage is unobservable.

## 7. Reproducibility

Commands (from the repository root; the Temporal server must be running):

```bash
uv run python experiments/recovery_experiments.py --runs 5
uv run python experiments/real_llm_experiments.py
uv run python experiments/analyze_results.py
uv run pytest tests -q
uv run ruff check .
```

Raw results:

- `experiments/results/recovery_experiments.json` (45 results: 5 runs × 9
  scenarios)
- `experiments/results/recovery_experiments.csv`
- `experiments/results/real_llm_experiments.json` (2 results: baseline +
  `llm_kill`)
- `experiments/results/real_llm_experiments.csv`
- `experiments/results/summary.json`
- `experiments/results/summary.md`

Charts:

- `experiments/charts/completion_time_by_scenario.png`
- `experiments/charts/recovery_time_components.png`
- `experiments/charts/repeated_calls_by_scenario.png`
- `experiments/charts/duplicate_publications.png`
- `experiments/charts/real_llm_tokens.png`

Verification:

- `uv run python experiments/analyze_results.py` → all invariant checks passed.
- `uv run pytest tests -q` → **121 passed** (includes the Temporal recovery
  tests and the new token-usage logging tests).
- `uv run ruff check .` → **All checks passed!**
- The report numbers were copied from `experiments/results/summary.md`, which is
  regenerated from the raw JSON by `experiments/analyze_results.py`.
- A pre-existing SQLite WAL pragma race in `job_registry.py`/`storage.py` was
  fixed by tolerating a concurrent first-time WAL switch; this does not change
  Workflow or Activity behavior.

## 8. Limitations

- Simulated experiments use deterministic simulators, not a real LLM or
  OpenViking; token usage and monetary cost are not applicable.
- Real-LLM experiments are limited to one baseline and one recovery run;
  provider-side token usage for the killed attempt is unobservable; monetary
  cost is unavailable because no pricing is documented.
- The real-LLM recovery uses a test-only `decide_timeout_seconds=20.0` override
  and a short sticky-queue timeout in the experiment worker; production defaults
  are 120s and the default sticky timeout. The recovery time is dominated by
  the timeout used to detect the lost worker; the Activities do not heartbeat.
- The strict between-steps scenario uses a test-only workflow-task pause hook
  pinned to `temporalio 1.38.0`; the gate-based scenario is not equivalent to
  the strict between-steps scenario.
- Part 2 (event-driven lifecycle, cancellation, deadlines/races) and Part 3
  (backpressure/fair scheduling) are not implemented; the report states the
  current rules and that fairness is not yet implemented.
- The real-LLM experiment uses a unique task queue and temporary storage/trace
  directories; it does not exercise the job registry/starter path. The
  production worker/starter path is documented in `README.md` and was used for
  the existing trace.
- The simulated experiments use `make_job()` with short timeout overrides (2s)
  to keep the experiments fast; production defaults are longer.
- The `lost_publish_ack` and `lost_publish_ack_kill` scenarios use the real
  `SqlitePublicationStore`; the other simulator Activities are deterministic.
- The `between_steps_kill` scenario's kill lands during the workflow task
  activation for the tool result, before the workflow code runs; the history
  validator confirms the next Activity was not scheduled/started.
- The `next_activity_gated_kill` scenario is gate-based; the next Activity has
  started and is blocked at a gate.
- The `transient_retries` scenario's delays are ~1s and ~2s; the test asserts
  ranges.
- The `permanent_error` scenario fails after 1 attempt; its completion time is
  shorter than the baseline, so the overhead is negative.

## 9. Raw result excerpts

Simulated `llm_kill` run 0 measurements (from
`experiments/results/recovery_experiments.json`):

```json
{
  "scenario": "llm_kill",
  "run_index": 0,
  "status": "SUCCEEDED",
  "measurements": {
    "completion_time_seconds": 4.172,
    "kill_to_restart_seconds": 2.094,
    "restart_to_resumed_seconds": 0.859,
    "restart_to_completion_seconds": 2.0,
    "repeated_llm_calls": 1,
    "repeated_tool_calls": 0,
    "repeated_publish_calls": 0,
    "duplicate_logical_publications": 0,
    "publication_duplicate_flag": false
  },
  "sqlite_rows_for_key": 1
}
```

Real-LLM `llm_kill` result (from
`experiments/results/real_llm_experiments.json`):

```json
{
  "scenario": "llm_kill",
  "status": "SUCCEEDED",
  "answer": "Sam Bankman-Fried",
  "duration_seconds": 31.125,
  "decide_timeout_seconds": 20.0,
  "kill_to_restart_seconds": 2.203,
  "restart_to_resumed_seconds": 18.77,
  "restart_to_completion_seconds": 28.859,
  "measurements": {
    "llm_attempts": 4,
    "llm_completed_calls": 3,
    "repeated_llm_calls": 1,
    "tool_attempts": 2,
    "publish_attempts": 1,
    "token_usage_available": true,
    "token_usage": {"input": 7928, "output": 105, "total": 8033}
  },
  "sqlite_rows_for_key": 1,
  "duplicate_logical_publications": 0
}
```

The full raw records (including simulator logs, attempt timestamps, Workflow
history at the kill point, and per-call token usage) are in the JSON files
listed in Section 7.

