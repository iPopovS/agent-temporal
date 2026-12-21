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

For the durable Temporal agent jobs (worker, starter, approval events, recovery
experiments), see [Temporal agent jobs](#temporal-agent-jobs) below.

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

## Temporal agent jobs

The durable agent-job harness is built on Temporal. The Workflow owns the job
lifecycle; every LLM call, tool call, storage write and publication runs in an
Activity. The existing CLI agent above is unchanged.

### Why Temporal

- **Durable Workflow history.** Temporal persists the Workflow event history.
  The Workflow's state is reconstructed by replay, and completed Activity
  results are stored in the history, so a Worker restart resumes the job
  automatically without manually changing its state.
- **Activities for LLM/tool I/O.** Non-deterministic I/O (LLM calls, tool
  calls, file/SQLite writes, publication) runs in Activities. The Workflow
  itself only orchestrates and stays deterministic and replayable.
- **Retries.** Each Activity has a bounded `RetryPolicy` with exponential
  backoff and non-retryable error types, so transient failures are retried and
  permanent failures fail fast.
- **Timers.** `workflow.wait_condition(..., timeout=remaining)` implements the
  approval wait and deadline enforcement with durable timers that survive
  Worker restarts.
- **Updates and Queries.** `submit_event` is a Workflow Update for external
  approval/rejection events (synchronous `EventAck`); `get_state` is a Workflow
  Query for status snapshots.
- **Idempotency.** The publication store's `idempotency_key` primary key gives
  exactly one logical publication per `(job_id, publish:final)` key, and the
  job registry's unique `(tenant_id, idempotency_key)` makes job creation
  idempotent.

> Note: `temporalio-langgraph` is declared in `pyproject.toml`, but the
> implementation uses the Temporal Python SDK (`temporalio`) directly. The
> decision Activity reuses the LangGraph agent's `make_model()` and
> `next_ai_message()` helpers from `agent.py`.

### Architecture

| Component | File | Role |
| --- | --- | --- |
| Workflow | `src/openviking_agent/temporal/workflows.py` | `AgentJobWorkflow`: durable orchestration, deadline/step checks, Activity calls, approval wait, `submit_event` Update, `get_state` Query, terminal status. |
| Activities | `src/openviking_agent/temporal/activities.py` | `decide_next_action`, `execute_tool`, `save_draft`, `save_final_report`, `publish_report`. |
| LangGraph agent | `src/openviking_agent/agent.py` | `make_model()`, `next_ai_message()`, `build_agent()`; system prompt, finalize rule, tool binding. The decision Activity reuses `make_model`/`next_ai_message`; the CLI uses `build_agent()`. |
| Decision tool | `src/openviking_agent/temporal/decision_tools.py` | `request_approval` tool bound only by the decision Activity; intercepted as `REQUEST_APPROVAL` instead of being executed. |
| Retrieval | `src/openviking_agent/temporal/retrieval.py` | `AccessScope`, `run_tool`, `get_tool_registry`, `ToolNotFoundError`; enforces the job's `document_ids` scope. |
| Storage | `src/openviking_agent/temporal/storage.py` | `LocalReportStore` (drafts/final reports), `SqlitePublicationStore` (idempotent publications), `get_report_store()`, `get_publication_store()`. |
| Job registry (Task 2) | `src/openviking_agent/temporal/job_registry.py` | `SqliteJobRegistry`, `create_job`, `IdempotencyConflictError`, `get_job_registry()`; unique `(tenant_id, idempotency_key)`. |
| Worker | `src/openviking_agent/temporal/worker.py` | Connects to `TEMPORAL_ADDRESS`, registers `AgentJobWorkflow` and the five Activities on `TASK_QUEUE`. |
| Starter | `src/openviking_agent/temporal/starter.py` | CLI: builds `JobInput`, calls `create_job`, waits for `JobResult`, prints the result. |
| Logging (Task 3) | `src/openviking_agent/temporal/logging.py` | JSON-line structured logs, redaction/truncation, per-job JSONL trace, replay-aware workflow logging. |
| Simulators (Task 4, test-only) | `src/openviking_agent/temporal/simulators.py`, `sim_worker.py`, `sim_harness.py` | Deterministic Activities, simulator worker, scenario harness. |
| Experiments (Task 4) | `experiments/recovery_experiments.py` | Runs the nine recovery scenarios and writes JSON/CSV results. |
| Models | `src/openviking_agent/temporal/models.py` | `TASK_QUEUE`, statuses, `JobInput`, `ApprovalEvent`, `EventAck`, `JobState`, `JobStateView`, `JobResult`, etc. |

Flow:

1. The starter builds a `JobInput` and calls `create_job(client, job)`. The job
   registry registers the job under `(tenant_id, idempotency_key)` and starts
   `AgentJobWorkflow` with Workflow ID = `job_id` on task queue
   `openviking-agent-jobs`.
2. `AgentJobWorkflow.run` initializes `JobState` (`QUEUED`), checks the
   deadline, sets `RUNNING`, and loops:
   - Check the deadline and the step limit (`max_steps`).
   - Call `decide_next_action` -> `DecisionResult` with action `CALL_TOOL`,
     `REQUEST_APPROVAL` or `COMPLETE`.
   - `CALL_TOOL`: call `execute_tool`, append the `ToolResult` to
     `agent_state` and a `StepRecord` to `completed_steps`, increment the step.
   - `REQUEST_APPROVAL`: call `save_draft`, set `WAITING_EVENT`, wait on
     `workflow.wait_condition` for the `submit_event` Update. Approved: continue
     with `approval_granted=True` and the pending draft. Rejected: `FAILED`
     (`approval_rejected`). Deadline: `TIMED_OUT` (`deadline_expired`).
   - `COMPLETE`: call `save_final_report`, then `publish_report` with
     `idempotency_key = f"{job_id}:publish:final"`, then `SUCCEEDED`.
3. `get_state` returns a `JobStateView` snapshot; `submit_event` validates and
   applies an `ApprovalEvent` and returns an `EventAck`.

The Workflow never performs LLM, tool, file or SQLite I/O itself. The
Activities do the heavy imports (LangChain, OpenViking, the agent) lazily.

The decision Activity (`decide_next_action`) runs one model turn with
`agent.next_ai_message` and the tools from `viking_tools.ALL_TOOLS` plus
`request_approval`. It maps the AI message to a `Decision`:
`request_approval` -> `REQUEST_APPROVAL`; any other tool call -> `CALL_TOOL`;
no tool call -> `REQUEST_APPROVAL` when `require_approval` is set and approval
has not been granted, otherwise `COMPLETE`. When approval has been granted and
a pending draft exists, it short-circuits to `COMPLETE` with the draft without
calling the model. On the last allowed step
(`step_number >= max_steps - 1`) it forces the model to finalize without tools.

The retrieval layer (`retrieval.py`) is the enforcement point for the job's
document scope: `keyword_search` passes `document_ids` to `search_documents`;
URI-scoped tools (`read_file`, `read_summary`, `viking_grep`) return
`Access denied: ...` for out-of-scope URIs; `browse` output is filtered to
in-scope URIs. `tenant_id` is threaded through `AccessScope`.

### Where durable state is stored

| State | Location | Notes |
| --- | --- | --- |
| Workflow state and completed Activity results | Temporal event history | `JobState` (`agent_state`, `completed_steps`, `approval_id`, `draft_*`, `report_*`, `publication`, `processed_event_ids`) is reconstructed by replay. **There is no separate external Workflow-state database.** |
| Drafts and final reports | `reports/<tenant>/<job>/drafts/<draft_id>.md`, `reports/<tenant>/<job>/final.md` | Local files written atomically (temp file + `os.replace`). Override the root with `REPORTS_DIR` (default `<repo>/reports`). |
| Publications | `reports/publications.db` (SQLite table `publications`, primary key `idempotency_key`) and `reports/publications/pub-<sha256[:16]>.json` | Override with `PUBLICATIONS_DB` and `PUBLICATIONS_DIR`. |
| Job registry (Task 2) | `reports/jobs.db` (SQLite table `jobs`, primary key `(tenant_id, idempotency_key)`, `job_id` UNIQUE) | Registry statuses `REGISTERED`/`STARTED` are separate from Workflow statuses. Override with `JOBS_DB` or `REPORTS_DIR`. |
| Structured logs / traces | stderr JSON lines; `traces/temporal/<job_id>.jsonl`; CLI text trace `traces/trace-*.txt` | Override the trace base with `TEMPORAL_TRACE_DIR` (worker default `traces`; starter only when set). |

`reports/` and `traces/` are gitignored runtime directories.

### Activity execution guarantees and repeatable results

Temporal Activities are **at-least-once**: if a Worker crashes or an Activity
times out after the side effect but before the result is recorded, Temporal
retries the Activity. The Workflow does not re-execute an Activity whose result
is already in the event history (for example, after a between-steps Worker
kill, the completed `execute_tool` result is replayed and the tool is not
called again).

Which Activity results can be repeated:

| Activity | Physical work | Can repeat? | Duplicate logical side effect? |
| --- | --- | --- | --- |
| `decide_next_action` | LLM call | Yes (after Worker loss/timeout) | No external side effect; repeated calls may consume tokens. |
| `execute_tool` | Tool call (read-only corpus search/read) | Yes | No; the tools are read-only. |
| `save_draft` | File write | Yes | No; it overwrites the same deterministic path (`drafts/<draft_id>.md`) atomically. |
| `save_final_report` | File write | Yes | No; it overwrites the same deterministic path (`final.md`) atomically. |
| `publish_report` | SQLite insert + JSON artifact | Yes | No; `idempotency_key` is the primary key, so a retry returns the existing publication with `duplicate=True` and does not insert a second row. |

**Exactly-once boundary:** one logical publication per
`(job_id, publish:final)` idempotency key. This is demonstrated by the
`lost_publish_ack` and `lost_publish_ack_kill` experiments (one SQLite row,
`duplicate=True` on retry, `duplicate_logical_publications=0`). There is **no**
exactly-once claim for LLM calls, tool calls, or the physical execution of
storage writes; repeated physical computation is possible and is measured by
the recovery experiments (`repeated_llm_calls`, `repeated_tool_calls`,
`repeated_publish_calls`).

### Retry policies, timeouts, and limits

Exact values from `src/openviking_agent/temporal/workflows.py`:

| Activity | `start_to_close` | `schedule_to_close` | Retry policy |
| --- | --- | --- | --- |
| `decide_next_action` | `DECIDE_TIMEOUT = 120s` | `DECIDE_SCHEDULE_TIMEOUT = 5m` | `DECIDE_RETRY`: `initial_interval=1s`, `backoff_coefficient=2.0`, `maximum_interval=15s`, `maximum_attempts=3`; non-retryable `InvalidInput`, `PermissionDenied`, `ConfigurationError`. |
| `execute_tool` | `TOOL_TIMEOUT = 30s` | `TOOL_SCHEDULE_TIMEOUT = 2m` | `TOOL_RETRY`: `initial_interval=1s`, `backoff_coefficient=2.0`, `maximum_interval=15s`, `maximum_attempts=3`; non-retryable `InvalidInput`, `PermissionDenied`. |
| `save_draft`, `save_final_report` | `STORAGE_TIMEOUT = 30s` | `STORAGE_SCHEDULE_TIMEOUT = 2m` | `STORAGE_RETRY`: `initial_interval=1s`, `backoff_coefficient=2.0`, `maximum_interval=15s`, `maximum_attempts=3`; no non-retryable list. |
| `publish_report` | `STORAGE_TIMEOUT = 30s` | `STORAGE_SCHEDULE_TIMEOUT = 2m` | `PUBLISH_RETRY`: `initial_interval=1s`, `backoff_coefficient=2.0`, `maximum_interval=15s`, `maximum_attempts=5`; no non-retryable list. |

- **Deadline handling.** `JobInput.deadline_at` is an absolute UTC deadline
  (the starter sets `now + --deadline-seconds`, default 600s). The Workflow
  checks it before starting, at the top of each loop iteration, before each
  Activity, and during the approval wait. `_call_activity` caps
  `start_to_close_timeout` at `min(configured, remaining)`; if the deadline has
  already passed it raises `_DeadlineExpired`. Deadline expiry finishes
  `TIMED_OUT` with `error="deadline_expired"` (including when an Activity fails
  after the deadline, and when the approval wait times out).
- **Step limit.** `max_steps` defaults to `16` (`JobInput` and starter
  `--max-steps`). The loop checks `step_number >= max_steps` before calling
  `decide_next_action`; exceeding it finishes `FAILED` with
  `error="step_limit_exceeded"`. The decision Activity sets
  `force_finalize = step_number >= max_steps - 1` so the model is asked to
  finalize on the last step. `agent.py` also has `MAX_STEPS = 16` and
  `_should_finalize` (16 AI turns or a repeated tool call) for the CLI and the
  decision turn.

- **Error mapping.** `decide_next_action` raises `ApplicationError` with
  `type="ConfigurationError"` (non-retryable) for missing LLM settings and
  `type="LLMError"` (retryable) for LLM call failures. `execute_tool` raises
  `InvalidInput` (non-retryable) for unknown tools or invalid arguments and
  `ConfigurationError` (non-retryable) for a missing retrieval corpus. Other
  exceptions propagate and are retried by the policy.
- **Test-only overrides.** `JobInput` has optional
  `decide_timeout_seconds`, `tool_timeout_seconds` and
  `storage_timeout_seconds` (default `None` = production defaults). The
  experiments use short overrides to stay fast.
- **Previews.** `PREVIEW_CHARS = 500` limits `StepRecord.result_preview` and
  log `result_preview`; the full tool result is kept in `agent_state` in the
  Workflow history.

### Job format

`JobInput` (`src/openviking_agent/temporal/models.py`):

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `job_id` | `str` | required | Workflow ID. The starter generates `job-<uuid4>` when `--job-id` is omitted. |
| `tenant_id` | `str` | required | Tenant identifier. Starter `--tenant` default `tenant-demo`. |
| `created_at` | `datetime` | required | UTC creation time. The starter sets `now`. |
| `deadline_at` | `datetime` | required | Absolute UTC deadline. The starter sets `now + --deadline-seconds` (default 600). |
| `priority` | `int` | required | Starter `--priority` default `0`. Recorded in the job/registry; no scheduling or priority enforcement yet (Part 3). |
| `idempotency_key` | `str` | required | Job-creation idempotency key, scoped to `tenant_id`. Starter `--idempotency-key` default `<tenant>:<job_id>`. |
| `document_ids` | `list[str]` | required | Opaque document IDs in scope. Starter `--document-id` is repeatable, default `[]` (empty = no document restriction in `retrieval.py`). |
| `question` | `str` | required | The question for the agent. Starter positional `question` (one or more words). |
| `require_approval` | `bool` | `False` | If true, the decision Activity turns a final answer into `REQUEST_APPROVAL` until approval is granted. Starter `--require-approval`. |
| `max_steps` | `int` | `16` | Step limit. Starter `--max-steps` default 16. |
| `decide_timeout_seconds` | `float \| None` | `None` | Optional deterministic start-to-close override for `decide_next_action`; `None` = `DECIDE_TIMEOUT` (120s). Used by experiments/tests. |
| `tool_timeout_seconds` | `float \| None` | `None` | Optional override for `execute_tool`; `None` = `TOOL_TIMEOUT` (30s). |
| `storage_timeout_seconds` | `float \| None` | `None` | Optional override for `save_draft`/`save_final_report`/`publish_report`; `None` = `STORAGE_TIMEOUT` (30s). |

Starter CLI (`python -m openviking_agent.temporal.starter`):

| Option | Default | Notes |
| --- | --- | --- |
| `question` (positional, `nargs="+"`) | required | Joined with spaces; must not be empty. |
| `--tenant` | `tenant-demo` | Tenant ID. |
| `--deadline-seconds` | `600` | Deadline in seconds from now. |
| `--priority` | `0` | Job priority. |
| `--require-approval` | `False` | Require human approval before publishing. |
| `--max-steps` | `16` | Maximum agent steps. |
| `--document-id` | `[]` (repeatable) | Document ID in scope. |
| `--job-id` | `None` (generates `job-<uuid4>`) | Explicit job ID; also the Workflow ID. |
| `--idempotency-key` | `None` (derives `<tenant>:<job_id>`) | Job-creation idempotency key, scoped to the tenant. |

The starter prints `job_id`, `status`, the report (if any), `error` (if any)
and `publication` (if any) to stdout after the Workflow completes. It logs
`job_created`, `job_finished`, `job_creation_failed` and `job_failed` as JSON
lines to stderr; `job_created` includes the `job_id` and `idempotency_key`.

Idempotent job creation (Task 2): the registry enforces a unique
`(tenant_id, idempotency_key)`. A repeated request with the same key and the
same logical payload (`question`, `document_ids` order-insensitive,
`require_approval`, `max_steps`, `priority`) returns the original job and does
not start a second Workflow. A different payload raises
`IdempotencyConflictError` (the starter exits with the error). Registry
statuses are `REGISTERED` (row exists, Workflow start not confirmed) and
`STARTED` (Workflow start confirmed; a retry returns the existing job without
calling `start_workflow` again). The Workflow is started with
`id=job_id` and `WorkflowIDReusePolicy.REJECT_DUPLICATE`;
`WorkflowAlreadyStartedError` is treated as already started.

### Event format

`ApprovalEvent` (`src/openviking_agent/temporal/models.py`):

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `event_id` | `str` | yes | Unique event ID; used for deduplication. |
| `job_id` | `str` | yes | Must match the Workflow's `job_id`. |
| `event_type` | `str` | yes | Must be `APPROVAL_RESPONSE` (`EVENT_APPROVAL_RESPONSE`). |
| `approval_id` | `str` | yes | Must match the current `approval_id` (`<job_id>:approval:<step_number>`). |
| `decision` | `str` | yes | `APPROVED` or `REJECTED` (`DECISION_APPROVED` / `DECISION_REJECTED`). |
| `reason` | `str \| None` | no (default `None`) | Rejection reason; stored in `rejection_reason` when rejected. |

Events are submitted through the `submit_event` Workflow Update, which returns
an `EventAck(accepted, reason, status)` synchronously. The `approval_id` is
generated when the Workflow enters `WAITING_EVENT` as
`f"{job_id}:approval:{step_number}"`; the draft ID is
`f"{job_id}:draft:{step_number}"` (or the decision's `draft_id`). Read the
current `approval_id` from the `get_state` Query or the `approval_wait_started`
log.

Validation order in `submit_event` (first failing check wins):

| Check | Rejection `reason` | Notes |
| --- | --- | --- |
| Workflow state not initialized | `not_initialized` | `status=QUEUED`. |
| `event_id` already processed | `duplicate_event` | No state change. |
| `event.job_id != state.job_id` | `job_id_mismatch` | Details include `expected_job_id`. |
| `state.status in TERMINAL_STATUSES` | `job_terminal` | Terminal state never changes. |
| `state.status != WAITING_EVENT` | `not_waiting_for_approval` | For example `RUNNING` or `QUEUED`. |
| `event.event_type != APPROVAL_RESPONSE` | `unsupported_event_type` | Only `APPROVAL_RESPONSE` is supported. |
| `event.approval_id != state.approval_id` | `approval_id_mismatch` | Details include `expected_approval_id`. |
| `event.decision not in (APPROVED, REJECTED)` | `invalid_decision` | Only `APPROVED` / `REJECTED`. |
| All checks pass | `accepted` | `accepted=True`; adds `event_id` to the processed set; sets the approval result and rejection reason. |

- **Deduplication.** Processed `event_id` values are kept in
  `_processed_event_ids` and `state.processed_event_ids` (durable via the
  Workflow history). A repeated `event_id` is rejected with `duplicate_event`
  and does not change state or trigger a second transition/publication.
- **Invalid-state handling.** Events received while `RUNNING`/`QUEUED` are
  rejected with `not_waiting_for_approval`; events after a terminal status are
  rejected with `job_terminal`; wrong `job_id`, wrong `approval_id`,
  unsupported `event_type` and invalid `decision` are rejected with the reasons
  above. Rejections are logged at warning level with `event_id`, `event_type`,
  `approval_id`, `decision`, `accepted`, `reason` and `status`.
- **Terminal-state rules.** `TERMINAL_STATUSES = {SUCCEEDED, FAILED, CANCELLED,
  TIMED_OUT}`. Once a terminal status is set, the Workflow returns `JobResult`
  and the status never changes; events that reach the handler while the status
  is terminal are rejected with `job_terminal`. Once the Workflow execution has
  completed, Temporal itself rejects new Updates with `workflow execution
  already completed` (the `job_terminal` check is the handler-level guard,
  covered by the direct handler test). Approval rejection finishes `FAILED`
  with `error="approval_rejected"` and `rejection_reason` set (no publication).
  Approval timeout finishes `TIMED_OUT` with `error="deadline_expired"` (no
  publication).
- **Current race rule (approval vs deadline).** The Workflow is single-threaded
  and processes the `submit_event` Update in its event loop. If the Update is
  accepted while `WAITING_EVENT`, it sets the approval result and wakes
  `workflow.wait_condition`; the Workflow then continues (approved) or fails
  (rejected). If the deadline expires first, the wait times out and the
  Workflow finishes `TIMED_OUT`; a later approval event is rejected with
  `job_terminal`. Cancellation is not implemented (Part 2), so there is no
  cancellation race yet.

### Status model

| Status | Meaning | Part |
| --- | --- | --- |
| `QUEUED` | Initial state set in `_initialize`; immediately transitions to `RUNNING` (or `TIMED_OUT` if the deadline is already expired). No queue/scheduling yet. | Part 1 (initial state); scheduling is Part 3. |
| `RUNNING` | The Workflow is executing steps. | Part 1. |
| `WAITING_EVENT` | Waiting for an approval event (`workflow.wait_condition`). | Part 1/Part 2 (approval wait implemented). |
| `SUCCEEDED` | Final report saved and published. | Part 1. |
| `FAILED` | Step limit, approval rejected, Activity failure, or unknown action. | Part 1. |
| `CANCELLED` | Defined in the model and `TERMINAL_STATUSES`, but no cancellation operation is implemented. | Part 2 (not implemented). |
| `TIMED_OUT` | Deadline expired (including while waiting for approval). | Part 1/Part 2. |

Transitions:

- `QUEUED -> RUNNING` (normal start) or `QUEUED -> TIMED_OUT` (deadline already
  expired).
- `RUNNING -> WAITING_EVENT` (approval requested).
- `WAITING_EVENT -> RUNNING` (approved), `WAITING_EVENT -> FAILED` (rejected),
  or `WAITING_EVENT -> TIMED_OUT` (deadline).
- `RUNNING -> SUCCEEDED` (complete + save + publish), `RUNNING -> FAILED` (step
  limit, Activity failure, unknown action), or `RUNNING -> TIMED_OUT`
  (deadline).
- Terminal statuses: `SUCCEEDED`, `FAILED`, `CANCELLED`, `TIMED_OUT`.

`CANCELLED` is never set by the current Workflow. Cancellation, scheduling and
backpressure are later parts (Part 2/Part 3); the `priority` field is recorded
but not used for scheduling yet.

### Setup

#### Python and dependencies

- Python **3.12** (`.python-version` contains `3.12`; `pyproject.toml` has
  `requires-python = ">=3.12"`). `uv` reads `.python-version`.
- Install the exact locked environment from the committed `uv.lock`:

  ```bash
  uv sync --frozen
  ```

  `uv sync --frozen` installs the versions pinned in `uv.lock` without updating
  the lockfile; `uv sync --locked` is equivalent in that it asserts the lockfile
  is up to date and installs from it. `pyproject.toml` uses version ranges
  (for example `temporalio>=1.38.0`), but `uv.lock` pins exact versions (for
  example `temporalio 1.38.0`, `langgraph 1.2.25`, `langchain-openai 1.8.5`,
  `pydantic 2.14.4`, `pytest 9.2.0`, `ruff 0.17.6`). **Do not remove
  `uv.lock`.** If you change `pyproject.toml`, run `uv lock` and commit the
  updated `uv.lock`.
- The `dev` dependency group (`pytest`, `pytest-asyncio`, `ruff`, `pandas`,
  `matplotlib`) is installed by `uv sync` by default. Use `uv run ...` to run
  commands in the project environment.

#### Environment variables

Copy `.env.example` to `.env` and fill in the values. `.env` is gitignored;
never commit secrets.

| Variable | Default | Read by |
| --- | --- | --- |
| `OPENVIKING_URL` | `http://localhost:1933` | `agent.py` / `viking_tools.py` (loaded from `.env` via `load_dotenv()`). |
| `OPENVIKING_API_KEY` | empty | Same; leave empty if the server does not require authentication. |
| `LLM_URL` | required for real LLM | Same. |
| `LLM_API_KEY` | required for real LLM | Same. |
| `MODEL` | required for real LLM | Same. |
| `TEMPORAL_ADDRESS` | `localhost:7233` | Worker, starter, experiments (process environment). |
| `REPORTS_DIR` | `<repo>/reports` | Storage Activities and job registry (process environment). |
| `PUBLICATIONS_DB` | `<REPORTS_DIR>/publications.db` | `publish_report` / `get_publication_store()` (process environment). |
| `PUBLICATIONS_DIR` | `<REPORTS_DIR>/publications` | `publish_report` / `get_publication_store()` (process environment). |
| `JOBS_DB` (optional) | `<REPORTS_DIR>/jobs.db` | Job registry (process environment). |
| `TEMPORAL_TRACE_DIR` (optional) | `traces` (worker); unset (starter) | Structured per-job JSONL trace (process environment). |

`OPENVIKING_*`, `LLM_*` and `MODEL` are loaded from `.env` by `agent.py` and
`viking_tools.py`. The worker, starter and experiments read `TEMPORAL_ADDRESS`,
`REPORTS_DIR`, `PUBLICATIONS_DB`, `PUBLICATIONS_DIR`, `JOBS_DB` and
`TEMPORAL_TRACE_DIR` from the process environment; export them in your shell to
override the defaults (the defaults work for a local setup).

#### Temporal server

Start a local Temporal development server (gRPC `localhost:7233`, Web UI
`http://localhost:8233`). Either option works:

**Option A: Docker Compose** (pinned image, no secrets):

```bash
docker compose up -d
docker compose logs -f temporal   # optional: watch startup
```

The repo-root `docker-compose.yml` runs `temporalio/admin-tools:1.32.3` with
`temporal server start-dev --ip 0.0.0.0 --ui-ip 0.0.0.0 --db-filename
/tmp/temporal.db`, exposing `7233` (gRPC) and `8233` (Web UI). The SQLite file
is inside the container, so Workflow history survives a container restart but
not `docker compose down`. Stop it with `docker compose down`.

**Option B: Temporal CLI** (no Docker):

```bash
temporal server start-dev
```

Add `--db-filename temporal.db` to persist Workflow history across restarts,
`--headless` to disable the Web UI, or `--port`/`--ui-port` to change ports.
The development server is for local use only.

**Address, namespace and task queue:**

- Temporal address: `TEMPORAL_ADDRESS` (default `localhost:7233`).
- Namespace: `default` (the client connects with `Client.connect(address)`
  without a namespace argument; the dev server creates the `default`
  namespace).
- Task queue: `openviking-agent-jobs` (`TASK_QUEUE` in
  `src/openviking_agent/temporal/models.py`), used by the worker, starter and
  `create_job`.
- Workflow type: `AgentJobWorkflow`; Workflow ID: `job_id`.
- The recovery experiments use unique task queues per scenario
  (`recovery-<scenario>-<hex>`), not the production task queue.

### Commands

Run these from the repository root. The worker and starter need the Temporal
server from the previous section; a real-LLM job also needs the OpenViking
service and the `.env` LLM settings.

**Start Temporal:**

```bash
docker compose up -d
# or: temporal server start-dev
```

**Start the worker** (terminal 1; leave it running):

```bash
uv run python -m openviking_agent.temporal.worker
```

The worker connects to `TEMPORAL_ADDRESS` (default `localhost:7233`), registers
`AgentJobWorkflow` and the five Activities on `openviking-agent-jobs`, and
writes JSON-line structured logs to stderr and `traces/temporal/<job_id>.jsonl`.

**Start a job** (terminal 2):

```bash
uv run python -m openviking_agent.temporal.starter \
  "Who is the individual associated with the cryptocurrency industry facing a criminal trial?" \
  --tenant tenant-a --job-id job-demo-1 --idempotency-key request-123
```

The starter registers the job idempotently, starts the Workflow, waits for the
result and prints `job_id`, `status`, the report, `error` (if any) and
`publication` (if any). Use `--job-id` so you know the Workflow ID while the
job is running. Re-running the same command with the same `--tenant` and
`--idempotency-key` and the same payload returns the original job instead of
creating a second one; a different payload exits with an idempotency conflict.

**Query status:**

```bash
temporal workflow query --workflow-id job-demo-1 --type get_state
```

This returns the `JobStateView` JSON (`status`, `step_number`,
`completed_steps`, `deadline_at`, `approval_id`, `approval_result`, `draft_id`,
`draft_uri`, `rejection_reason`, `report_uri`, `publication`, `error`).

**Submit an approval event:** start the job with `--require-approval` (the
starter blocks while the Workflow waits in `WAITING_EVENT`), read the
`approval_id` from `get_state` (it is `<job_id>:approval:<step_number>`), then:

```bash
temporal workflow update execute \
  --workflow-id job-demo-1 \
  --name submit_event \
  --input '{"event_id":"evt-1","job_id":"job-demo-1","event_type":"APPROVAL_RESPONSE","approval_id":"job-demo-1:approval:0","decision":"APPROVED","reason":null}'
```

The Update returns the `EventAck` JSON (`accepted`, `reason`, `status`). Use
`"decision":"REJECTED"` with an optional `"reason"` to reject; the job then
finishes `FAILED` with `error="approval_rejected"`. Repeating the same
`event_id` while the Workflow is still waiting returns `accepted=false,
reason="duplicate_event"`. The approval request consumes a step; leave enough
`--max-steps` for the post-approval completion (the default 16 is fine; with
`--max-steps 2` the job fails with `step_limit_exceeded` after approval).

**Cancel:** not implemented in the application (Part 2). The `CANCELLED` status
is defined in the model and `TERMINAL_STATUSES`, but no cancel operation, CLI
flag or HTTP endpoint sets it. `temporal workflow cancel --workflow-id
job-demo-1` is a Temporal-level cancellation that records
`WorkflowExecutionCancelRequested` and stops the Workflow; it does not set the
application `CANCELLED` status, run compensation, or change the documented
terminal-state rules.

**Run tests** (the Temporal tests need the Temporal server at
`TEMPORAL_ADDRESS` or `localhost:7233`):

```bash
uv run pytest tests -q
uv run pytest tests/test_recovery.py -q
uv run ruff check .
```

**Run the recovery experiments** (needs the Temporal server):

```bash
uv run python experiments/recovery_experiments.py --runs 5
```

Options: `--runs N`, `--scenario NAME` (repeatable), `--output-dir DIR`,
`--address HOST:PORT`, `--timeout SECONDS`. Results are written to
`experiments/results/recovery_experiments.json` and
`experiments/results/recovery_experiments.csv`.

**Run the real-LLM experiments** (needs the Temporal server, OpenViking, and
`.env`):

```bash
uv run python experiments/real_llm_experiments.py
```

**Regenerate the summary tables and charts**:

```bash
uv run python experiments/analyze_results.py
```

This writes `experiments/results/summary.json`,
`experiments/results/summary.md`, and charts under `experiments/charts/`. See
`PART_1_REPORT.md` for the Part 1 experimental report.

### Reproduce failures

The deterministic recovery experiments and their scenario table are documented
in [Temporal recovery experiments](#temporal-recovery-experiments) below and in
`experiments/README.md`. Run them with:

```bash
uv run python experiments/recovery_experiments.py
# or a single scenario:
uv run python experiments/recovery_experiments.py --scenario lost_publish_ack
```

The automated checks are:

```bash
uv run pytest tests/test_recovery.py -q
uv run pytest tests/test_agent_job_workflow.py -q
uv run pytest tests/test_job_registry.py -q
uv run pytest tests/test_temporal_logging.py -q
uv run pytest tests -q
```

`tests/test_recovery.py` covers the strict between-steps kill, the gate-based
kill, tool/LLM kill retries, lost publication acknowledgment (error and worker
kill), bounded transient retries (3 attempts, ~1s and ~2s delays, final
`FAILED`) and permanent errors (1 attempt, final `FAILED`).

### Real-LLM vs simulated experiments

**Simulated (deterministic, no real LLM or OpenViking).** The Task 4
experiments use the simulator worker (`openviking_agent.temporal.sim_worker`)
and deterministic Activities (`simulators.py`). Only the simulator
`publish_report` wrapper touches the real local `SqlitePublicationStore`, so
publication idempotency is exercised for real. Run:

```bash
uv run python experiments/recovery_experiments.py
```

Raw results live in `experiments/results/recovery_experiments.json` and
`experiments/results/recovery_experiments.csv`; the simulator config schema and
result fields are in `experiments/README.md`. The JSON includes the simulator
per-attempt log, attempt timestamps, recovery times, completion times with and
without failure, repeated LLM/tool/publish calls, duplicate logical
publications, SQLite row counts, worker PIDs and `history_at_kill`.

**Real-LLM.** Configure `.env` with `OPENVIKING_URL`, `OPENVIKING_API_KEY`,
`LLM_URL`, `LLM_API_KEY` and `MODEL`, start the OpenViking service and the
Temporal server, start the production worker
(`uv run python -m openviking_agent.temporal.worker`), and run the starter (or
the CLI agent `uv run openviking-agent "..."`). The real-LLM run requires the
OpenViking corpus (`data/`, gitignored and not committed) and the OpenViking
service. Outputs:

- Final report: `reports/<tenant>/<job>/final.md` (drafts under
  `reports/<tenant>/<job>/drafts/`).
- Publication: `reports/publications.db` and
  `reports/publications/pub-<hash>.json`.
- Structured logs: stderr JSON lines and `traces/temporal/<job_id>.jsonl`.
- CLI text trace: `traces/trace-*.txt`.

Real-LLM and simulated results are separate; do not mix them. The consolidated
Part 1 report is `PART_1_REPORT.md` at the repository root; it includes the
environment, raw measurement tables, charts, answers to the assignment report
questions, and the stated guarantees and limitations. The reproducible analysis
script is `experiments/analyze_results.py`; the real-LLM experiment script is
`experiments/real_llm_experiments.py`.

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


