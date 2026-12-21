# openviking-agent

Agentic RAG over the OpenViking document corpus (MultiHopRAG), built with
LangGraph and a durable Temporal job harness for long-running jobs.

## Setup

`.env` in the repo root (see `.env.example`):

```dotenv
OPENVIKING_URL=http://localhost:1933
OPENVIKING_API_KEY=

LLM_URL=https://{BASE_URL}/v1
LLM_API_KEY={API_KEY}
MODEL={MODEL}

# Optional
LLM_MAX_OUTPUT_TOKENS=2048
LOG_LEVEL=INFO
TEMPORAL_ADDRESS=localhost:7233
# REPORTS_DIR=
# PUBLICATIONS_DB=
# PUBLICATIONS_DIR=
```

Use `uv run --locked ...` so commands use the pinned `uv.lock`
(`temporalio==1.38.0`). The existing Temporal dev server (UI on port 8233),
OpenViking service and local `data/` corpus are expected to be running; do not
move, regenerate or delete `data/`.

## One-shot agent CLI

```bash
uv run openviking-agent "Who is the individual associated with the cryptocurrency industry facing a criminal trial?"
```

The answer goes to **stdout**. The run trace goes to **stderr** and to
`traces/trace-YYYYmmdd-HHMMSS.txt` (change the location with `--trace-dir`); it
records the request, every tool call with its arguments, every tool result and
the final answer.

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

## Temporal job harness

The Temporal stack provides durable Workflow history/replay, durable timers,
Activity dispatch and configurable retries/timeouts. All LLM, OpenViking/tool,
file and SQLite I/O happens in Activities; `AgentJobWorkflow` only makes
deterministic decisions from recorded state.

| Component | File | Role |
| --- | --- | --- |
| CLI starter | `src/openviking_agent/temporal/starter.py` | `create`, `status`, `run`; idempotent job creation |
| Job creation | `src/openviking_agent/temporal/job_creation.py` | deterministic IDs, request fingerprint, memo, Temporal policies |
| Worker | `src/openviking_agent/temporal/worker.py` | validates storage paths, registers Workflow/Activities on `openviking-agent-jobs` |
| Workflow | `src/openviking_agent/temporal/workflows.py` | `AgentJobWorkflow`: step loop, deadline checks, Activity policies, approval wait, `get_state` query, `submit_event` update |
| Activities | `src/openviking_agent/temporal/activities.py` | `decide_next_action`, `execute_tool`, `save_draft`, `save_final_report`, `publish_report` |
| Models | `src/openviking_agent/temporal/models.py` | serializable `JobInput`, `JobState`, `JobStateView`, `JobResult`, event/result payloads |
| Storage | `src/openviking_agent/temporal/storage.py` | atomic report files, SQLite idempotent publication sink, path helpers |
| Observability | `src/openviking_agent/temporal/observability.py` | structured correlated JSON logs, secret redaction |
| Retrieval scope | `src/openviking_agent/temporal/retrieval.py` | tenant/document access scope enforcement |

Execution flow: client `create` registers a deterministic job ID and starts one
Workflow; the Workflow loops `decide_next_action` → optional `execute_tool`
(and optional approval wait) → `save_final_report` → `publish_report`, then
returns `JobResult`. `JobState`, the resumable transcript and completed step
records live in Temporal history and are rebuilt by replay after a Worker
restart; reports and publication records live in external persistent storage.

### Running the Worker and CLI

```bash
# Terminal 1: Worker (listens on task queue openviking-agent-jobs)
uv run --locked python -m openviking_agent.temporal.worker

# Terminal 2: create a job; prints job_id and accepted metadata, does not wait
uv run --locked python -m openviking_agent.temporal.starter create \
  "Who is the individual associated with the cryptocurrency industry facing a criminal trial?" \
  --tenant tenant-a --idempotency-key request-123

# Inspect a running or closed job (job_id printed by create)
uv run --locked python -m openviking_agent.temporal.starter status <job_id>

# Optional blocking convenience: create and wait for the terminal result
uv run --locked python -m openviking_agent.temporal.starter run \
  "Who is the individual?" --tenant tenant-a --idempotency-key request-123
```

The legacy positional form without a subcommand is treated as `run`.
`create` does not wait for Workflow completion: it prints `job_id` and the
accepted job metadata (`tenant_id`, `idempotency_key`, `created_at`,
`deadline_at`, `priority`, `max_steps`) and exits.

`status <job_id>`:
- for a running execution, runs the existing `AgentJobWorkflow.get_state`
  Workflow Query and prints the durable state snapshot (`status`,
  `step_number`, `deadline_at`, approval/draft/report/publication fields);
- for a closed execution, reads the terminal Workflow result (`JobResult`) and
  execution description (Temporal `describe()` gives status and close time).
  `handle.result()` reads the Workflow close event, so it works on a closed
  handle even after the Worker has stopped;
- prints an error and exits non-zero if the execution is unknown.

Event submission and cancellation CLI operations belong to Part 2 and are not
implemented here. No HTTP API is provided.



### CLI defaults

| Option | Default | Meaning |
| --- | --- | --- |
| `--tenant` | `tenant-demo` | Tenant identifier; scopes the idempotency key |
| `--idempotency-key` | none (random `auto-<uuid>` per call) | Stable caller key for retry-safe creation; supply it when retries must deduplicate |
| `--deadline-seconds` | `600` | `deadline_at = created_at + deadline-seconds` |
| `--priority` | `0` | Carried on `JobInput`; not interpreted by the current scheduler |
| `--max-steps` | `16` | Maximum logical agent steps |
| `--require-approval` | `false` | Wait for an `APPROVAL_RESPONSE` before completing |
| `--document-id` | none (repeatable) | Restrict retrieval scope; empty means no restriction |
| `--job-id` | derived | Optional; if supplied it must equal the deterministic ID for `--tenant` + `--idempotency-key` |
| task queue | `openviking-agent-jobs` | Shared by Worker and starter (`models.TASK_QUEUE`) |
| Temporal address | `TEMPORAL_ADDRESS` or `localhost:7233` | Used by Worker and CLI |

Activity/timeout/retry defaults are defined in
`src/openviking_agent/temporal/workflows.py`:
`decide_next_action` 120s start-to-close / 5min schedule-to-close / 3 attempts;
`execute_tool`, `save_draft`, `save_final_report` 30s / 2min / 3 attempts;
`publish_report` 30s / 2min / 5 attempts; exponential backoff initial 1s,
coefficient 2.0, max interval 15s. Both timeouts are capped by the remaining
job deadline. Permanent error types (`InvalidInput`, `PermissionDenied`,
`ConfigurationError`) are not retried.

### Idempotent job creation

The logical job ID is deterministic and is also the Temporal Workflow ID:

```text
job_id = workflow_id = "job-" + sha256(f"{tenant_id}\0{idempotency_key}")[:32]
```

`create_job` calls `client.start_workflow` with the verified
`temporalio==1.38.0` policies
`WorkflowIDConflictPolicy.USE_EXISTING` (running duplicate returns the existing
execution) and `WorkflowIDReusePolicy.REJECT_DUPLICATE` (a closed execution is
never restarted). A closed duplicate raises `WorkflowAlreadyStartedError`,
which is caught and resolved to the existing handle by Workflow ID.

The accepted job's `job_id`, `tenant_id`, `idempotency_key`, `created_at`,
`deadline_at`, `priority`, `max_steps`, `require_approval` and a request
fingerprint are stored in the Workflow memo. A duplicate with the same tenant
and key:
- returns the original accepted job ID and original `created_at`/`deadline_at`
  (the first accepted request owns those fields);
- does not start a second Workflow, whether the first is running or closed;
- with a different logical payload raises `IdempotencyConflictError` and the
  CLI exits non-zero without creating another Workflow.

The request fingerprint covers `question`, `document_ids` (order-insensitive),
`priority`, `max_steps`, `require_approval` and the requested deadline duration
(`deadline_at - created_at`, i.e. `--deadline-seconds`). Dynamically generated
values including `job_id`, `created_at` and `deadline_at` are excluded, so an
identical retry is never treated as a different payload, while reusing a key
with a different requested deadline duration is rejected as a payload conflict.
Different tenants using the same key produce different deterministic IDs and do
not collide.
If `--idempotency-key` is omitted, a fresh random key is generated, so calls are
not deduplicated across retries.

Scope boundary: job-creation uniqueness relies on Temporal's Workflow ID
uniqueness and namespace retention of the closed execution. While the closed
execution is retained by the Temporal namespace, a repeated request maps to the
original job; after retention deletes the execution record, the same ID could be
started again. A long-term registry beyond retention would require an external
durable store (not added in Part 1).


### Idempotent publication

The existing `PublicationStore` abstraction and `SqlitePublicationStore` test
sink are reused; there is no second publication mechanism. The Workflow fixes
one stable key per logical publication
(`publish_idempotency_key(job_id) = "{job_id}:publish:final"`) and sends the
identical `PublishInput` on every retry attempt.

- SQLite table `publications` has `idempotency_key TEXT PRIMARY KEY`; uniqueness
  is enforced in durable storage (`PUBLICATIONS_DB`).
- `publication_id = "pub-" + sha256(idempotency_key)[:16]` is deterministic.
- Each logical publication writes one observable JSON artifact under
  `PUBLICATIONS_DIR` (`<publication_id>.json`).
- Repeated or concurrent calls with the same key return the same
  `publication_id`, no second database row and `duplicate=True` after the first
  insert. A retry after the database commit but before Activity acknowledgment
  returns the existing publication and recreates a missing artifact.
- Different keys create different logical publications/rows/artifacts.

Exact atomicity boundary: **one logical publication per `idempotency_key` in
this SQLite sink**. This is not a claim of exactly-once Activity execution or
exactly-once behavior in arbitrary external systems. Temporal Activity
execution is at-least-once; LLM/tool computations may repeat, and only
`publish_report` creates the deduplicated publication record. If an artifact
write succeeds but the SQLite INSERT rolls back, an orphan JSON file may remain,
but the deterministic `publication_id` path is reused/overwritten on retry.

### Persistent storage paths

| Env var | Default when unset | Used for |
| --- | --- | --- |
| `REPORTS_DIR` | `<repo>/reports` | drafts and final reports: `<root>/<tenant>/<job>/...` |
| `PUBLICATIONS_DB` | `<REPORTS_DIR>/publications.db` | SQLite idempotency store |
| `PUBLICATIONS_DIR` | `<REPORTS_DIR>/publications` | per-publication JSON artifacts |

`REPORTS_DIR`, `PUBLICATIONS_DB` and `PUBLICATIONS_DIR` must point to paths
that survive Worker replacement and are shared by every Worker that may execute
task queue `openviking-agent-jobs`. Otherwise a replacement Worker cannot
deduplicate a publication committed by the previous Worker, and `file://` URIs
returned in results may be unreadable. Defaults are local paths under the repo
checkout (suitable for one host running one or more Workers with the same
checkout; SQLite WAL + `BEGIN IMMEDIATE` + busy timeout handles local
concurrency). For multiple hosts, set all three variables to a shared mount
visible at the same path on every Worker; SQLite on a network filesystem is only
safe if it provides proper locking, otherwise replace the `PublicationStore`
implementation (the Protocol is the intended seam). The Worker validates/creates
these directories at startup and logs a structured `storage_paths_ready` event
with the resolved paths.


### State model and approval events

Job statuses: `QUEUED`, `RUNNING`, `WAITING_EVENT`, `SUCCEEDED`, `FAILED`,
`CANCELLED`, `TIMED_OUT` (terminal: `SUCCEEDED`, `FAILED`, `CANCELLED`,
`TIMED_OUT`). Temporal Workflow history is the source of truth for orchestration
state and replay; `get_state` returns `JobStateView`. Reports (`REPORTS_DIR`) and
publication records (`PUBLICATIONS_DB` / `PUBLICATIONS_DIR`) are external
artifacts; the returned `JobResult`/`JobStateView` carry their URIs and
publication result.

The existing approval event payload (`ApprovalEvent`, delivered through the
`submit_event` Workflow update) has fields:
- `event_id` — unique event identifier used for deduplication;
- `job_id` — must match the target job;
- `event_type` — must be `APPROVAL_RESPONSE`;
- `approval_id` — must match the current approval request
  (`"{job_id}:approval:{step}"`);
- `decision` — `APPROVED` or `REJECTED`;
- `reason` — optional rejection reason.

Processing rules/order: reject when Workflow state is uninitialized; reject a
duplicate `event_id` (in-memory + `processed_event_ids`); reject `job_id`
mismatch; reject if the job is already terminal; reject unless status is
`WAITING_EVENT`; reject unsupported event type; reject `approval_id` mismatch;
reject an invalid decision. Accepted events are recorded, wake the durable
wait, and return `EventAck(accepted=True, reason="accepted", status=...)`.
Rejected or late events return `accepted=False` with a machine-readable reason
and do not change terminal state. CLI event submission and cancellation belong
to Part 2 and are intentionally not implemented in this stage.

### Logging

Activities and Workflow code emit one JSON object per log record through the
Temporal context loggers: `event`, `component` (`activity`/`workflow`),
`job_id`, `tenant_id`, `step_number`, `workflow_id`, `workflow_run_id`; Activity
logs add `activity`, `attempt`, `activity_id`; Workflow logs add
`workflow_type`, `task_queue`. Prompts, tool results, drafts, reports, tool
argument values and secrets are not logged; secret-looking environment values
are redacted from logged/stored error messages. `worker.py` calls
`configure_logging()` (`LOG_LEVEL`, default `INFO`).

### Failure and recovery tests

`tests/temporal/` contains deterministic Part 1 failure/recovery tests using
`pytest`, the Temporal Python SDK test environment (`WorkflowEnvironment`) and
deterministic fake LLM/tool Activities. No paid model, API key or OpenViking
corpus is required.

| File | Purpose |
| --- | --- |
| `tests/temporal/fault_harness.py` | Test-only deterministic decision scripts, fault plans and attempt/step recorder for in-process Workers and the subprocess Worker. |
| `tests/temporal/worker_process.py` | Test-only Worker OS process used by the kill/restart tests and the experiment. |
| `tests/temporal/test_worker_termination.py` | Scenario 1 (Worker terminated between steps; no approval/event input) and Scenario 2 (Worker hard-killed during a tool Activity). |
| `tests/temporal/test_waiting_state_recovery.py` | Separate waiting-state recovery test (Worker replaced while the job waits for an approval event; the normal approval response is delivered after the restart). |
| `tests/temporal/test_lost_acknowledgment.py` | Scenario 3 (publication committed, Activity acknowledgment lost). |
| `tests/temporal/test_repeated_failures.py` | Scenario 4 (bounded transient retries/backoff, exhaustion, permanent error). |
| `tests/temporal/test_replay.py` | Replay of recorded history with `Replayer`: completed Activity results are reused. |
| `tests/temporal/test_fault_injection.py` | Harness unit tests and the guard that fault injection is test-scoped. |
| `tests/temporal/worker_restart_experiment.py` | Standalone Worker-restart integration experiment against the already-running Temporal Server. |

Fault injection is test-scoped and disabled by default: the fake Activities
exist only under `tests/temporal/`, are never imported by
`src/openviking_agent/temporal/` (production Activities are unchanged), and no
environment variable enables faults. A fault requires an explicit `FaultPlan`
passed to a test Worker (in-process or via the subprocess Worker's
`--config` JSON), matched by Activity name, logical step and attempt
(`FaultRule`). The fake storage Activities delegate to the real SQLite/file
sink under isolated test storage; fake `decide_next_action`/`execute_tool`
never call an LLM, OpenViking or the network. With the default empty plan the
fakes inject nothing. `test_fault_injection_is_test_scoped_and_has_no_environment_toggle`
asserts these properties.

What the scenarios prove:

1. **Worker terminated between steps** (`test_worker_terminated_between_steps_resumes_without_approval_event`):
   this test uses a normal job (`require_approval=False`) and supplies **no
   approval response, update, signal or any other event**. Worker 1 runs the
   two normal Temporal task-queue roles on the same task queue (a workflow-task
   Worker and an activity-task Worker). Step 0's tool Activity is
   controllably slow (2s), so while step 0 is running the workflow-task role is
   stopped (no workflow task is in flight); step 0's result is then completed
   by the activity role and durably recorded as `ActivityTaskCompleted` for
   `execute_tool` while no workflow-capable Worker is polling, so Temporal
   cannot run the workflow task that would schedule step 1. At that point
   history shows only the step-0 `decide_next_action` and `execute_tool`
   scheduled/started/completed (both with `identity=worker-1`) and no step-1
   decision, `save_final_report` or `publish_report`. Worker 1's activity role
   is then stopped (Worker 1 fully stopped; no Activity in flight). Worker 2
   (one Worker with workflows and activities) starts on the same task queue,
   picks up the pending workflow task, replays the existing Workflow from
   history (reusing step 0's recorded result) and executes step 1
   (`decide_next_action` → `save_final_report` → `publish_report`), all with
   `identity=worker-2` and `attempt=1`; the job finishes `SUCCEEDED`. Step 0 is
   not repeated; the recorder shows step 0 once on Worker 1 and step 1 only on
   Worker 2; history has no failed/timed-out attempts and one Scheduled event
   per logical Activity (decide twice: step 0 and step 1).

   **Waiting-state recovery (separate test)**:
   `test_waiting_state_recovery.py::test_worker_terminated_while_waiting_for_approval_preserves_wait_state`
   uses a `require_approval=True` job. Step 0 (`REQUEST_APPROVAL` +
   `save_draft`) completes and the Workflow pauses at its durable
   `wait_condition` (`WAITING_EVENT`). Worker 1 is stopped while waiting;
   Worker 2 starts and replays the wait state (`approval_id` and `draft_uri`
   are unchanged). Only after Worker 2 is running (no Worker-2 Activity has
   run yet) does the harness deliver the job's normal external
   `APPROVAL_RESPONSE` via `submit_event`; that event then resumes the job and
   `save_draft` is not repeated. This demonstrates recovery of a durable wait
   for an external event, not the between-steps escalation above.
2. **Worker terminated during an Activity** (`test_worker_hard_killed_during_tool_activity_times_out_and_retries`):
   a real Worker process runs a controllably slow `execute_tool` attempt and is
   **hard-killed** (`Process.kill()`); a replacement Worker process starts on
   the same task queue. Temporal's configured
   `TOOL_POLICY.start_to_close_timeout` (30s) detects the lost attempt and
   retries it: history shows one Activity Execution whose
   `ActivityTaskStarted(attempt=2)` carries the previous failure
   `timeout_failure_info.timeout_type = TIMEOUT_TYPE_START_TO_CLOSE` (message
   `activity StartToClose timeout`). The retry runs on the replacement Worker
   with the identical `ToolInput`, and the job resumes and succeeds. The lost
   attempt's external outcome is uncertain and the computation may (here,
   does) repeat; the test asserts attempts `[1, 2]`, never a single physical
   call.
3. **Side effect committed, acknowledgment lost** (`test_publication_committed_ack_lost_retries_without_duplicate`):
   the test publication Activity commits to the real SQLite sink under
   `tmp_path` and then fails before returning the result; Temporal retries with
   the identical `PublishInput`/idempotency key (`{job_id}:publish:final`).
   Attempt 1 is `duplicate=False`, attempt 2 is `duplicate=True` with the same
   `publication_id`; the table has one row, one JSON artifact exists and
   duplicate logical publications = 0. Boundary: one logical publication per
   idempotency key in this SQLite sink, not exactly-once Activity execution.
4. **Repeated transient failure** (`test_transient_failure_for_known_attempts_then_recovers`,
   `test_repeated_transient_failure_exhausts_retries_and_fails_clearly`,
   `test_permanent_error_is_not_retried`): a selected Activity fails for a
   known number of attempts. Recorded attempts (`[1, 2, 3]`, bounded by
   `TOOL_POLICY.retry_policy.maximum_attempts = 3`) and real delays (~1s then
   ~2s from the retry policy) show bounded exponential backoff. After
   exhaustion the Workflow is terminal `FAILED` with
   `activity_failed:execute_tool:ToolError: tool backend unavailable` and
   history `retry_state = RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED`. A permanent
   error (`ConfigurationError` / `InvalidInput`) is not retried: one attempt,
   `RETRY_STATE_NON_RETRYABLE_FAILURE`, no backoff, terminal `FAILED` with a
   readable reason.

`tests/temporal/test_replay.py` replays a completed run's history with
`Replayer(workflows=[AgentJobWorkflow])`: replay succeeds deterministically
(`replay_failure is None`), no fake Activity is invoked, and history contains
one Scheduled event per logical Activity. In the Worker-termination tests the
replayed Workflow on the replacement Worker likewise reuses completed Activity
results from history instead of recomputing them (the attempt recorder shows
step 0 ran once across both Workers).

Simulated results are kept separate from real-model measurements: all Stage 4
tests and the experiment use deterministic fake LLM/tool Activities. No real
LLM/API call is made and no token usage or cost is measured; simulated counts
are labelled `simulated_*` in the experiment output. Real-model runs and token
metrics are reported separately.

```bash
# Automated failure/recovery suite: uses WorkflowEnvironment (an ephemeral
# local dev server started and shut down by the tests), needs no model/API key
# and no external server. Scenario 2 waits the real 30s Start-To-Close timeout;
# the full directory runs in ~50s.
uv run --locked pytest tests/temporal -q

# Focused runs
uv run --locked pytest tests/temporal/test_worker_termination.py -q
uv run --locked pytest tests/temporal/test_waiting_state_recovery.py \
  tests/temporal/test_lost_acknowledgment.py \
  tests/temporal/test_repeated_failures.py tests/temporal/test_replay.py \
  tests/temporal/test_fault_injection.py -q

# Worker-restart integration experiment against the already-running Temporal
# Server (TEMPORAL_ADDRESS or --address; default localhost:7233). It does not
# start another server; it launches real Worker processes (worker_process.py),
# kills them and starts replacement processes on the same task queue, then
# prints a JSON summary with timings and attempt counts (~45s).
uv run --locked python tests/temporal/worker_restart_experiment.py
# optional explicit address / isolated work directory:
uv run --locked python tests/temporal/worker_restart_experiment.py \
  --address localhost:7233 --work-dir C:\temp\restart-experiment
```

Test/experiment isolation: every in-process test sets `REPORTS_DIR`,
`PUBLICATIONS_DB` and `PUBLICATIONS_DIR` under pytest `tmp_path`; subprocess
Workers receive `--storage-root` and set their own process environment from it;
the experiment uses a fresh temporary directory (`tempfile.mkdtemp`). Nothing
uses the repository's `reports/` or `data/` as scratch space.

Measured example from one run of the experiment against the local dev server
(simulated Activities, real wall-clock):

| Measurement | Between steps | During tool Activity |
| --- | ---: | ---: |
| Baseline simulated job completion | 0.17s | 0.17s |
| Completion with Worker kill and restart | 6.07s | 31.20s |
| Worker down (Worker 1 fully stopped to Worker 2 ready) | 2.81s | 2.85s |
| Workflow-task role stopped to step 0 recorded in history | 3.05s | — |
| Step 0 recorded to step 1 started | 2.84s | — |
| Replacement Worker ready to resumed processing / retry start | 0.03s | 28.13s |
| Lost attempt start to retry started | — | 31.01s |
| Simulated Activity attempts (decide / tool / draft / save / publish) | 2 / 1 / — / 1 / 1 | 2 / 2 / — / 1 / 1 |
| Repeated step-0 attempts after restart | 0 | — |
| Additional simulated tool attempts (vs baseline) | — | 1 |
| Harness approval/update/signal events supplied | 0 | 0 |
| Duplicate logical publications | 0 | 0 |
| Publication rows / artifacts | 1 / 1 | 1 / 1 |

The between-steps scenario supplies **no** approval, update, signal or state
change: Worker 2 resumes the existing Workflow purely by polling the same task
queue, and step 1's decision started 0.03s after Worker 2's ready marker. Most
of the elapsed time is Worker process startup and the controllably slow step-0
tool (3s, during which Worker 1's workflow-task role is already stopped); the
2.84s from "step 0 recorded" to "step 1 started" is ~0.0s to stop Worker 1's
activity role + 2.81s to start Worker 2 + 0.03s to resume. The during-Activity
retry starts ~31s after the lost attempt started: the configured 30s
Start-To-Close timeout detects the loss and the 1s initial retry backoff
follows; attempt 2 runs on the replacement Worker with the identical input.

### Validation commands

```bash
# Focused tests (unit tests need no server; integration tests use temporal server at TEMPORAL_ADDRESS/localhost:7233)
uv run --locked pytest tests/test_job_creation.py -q
# Full suite
uv run --locked pytest -q
# Lint
uv run --locked ruff check src tests
```

Tests isolate report/publication storage under temporary directories and never
wipe the repository's `reports/` or `data/`.

### Guarantee boundaries and out of scope

- Temporal provides durable Workflow state/history and replay, timers, Activity
  dispatch and retry scheduling; an Activity Execution is **at-least-once**.
- Application code provides the SQLite idempotency key for one logical
  publication per key in this sink, deterministic job creation via Workflow ID
  policies, atomic local file writes and `event_id` deduplication.
- Exactly-once is **not** claimed for arbitrary Activity side effects or for
  external systems outside the SQLite publication sink. Repeated LLM/tool calls
  are not duplicate publications.
- Job-creation idempotency relies on Temporal namespace retention of closed
  executions (see the scope boundary above).
- Not implemented in this stage: Part 2 cancellation/race semantics and event
  submission CLI; Part 3 fair scheduling, concurrency/admission limits and load
  experiments. No HTTP API is provided.

