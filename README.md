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

## Dataset

Download MultiHopRAG and rebuild the corpus mirror with:

```bash
uv run python Scripts/download_multihoprag.py
```

It writes `data/articles.jsonl` (609 articles), `data/queries.jsonl` (2,556
questions) and `data/multihoprag/<category>/<doc-id>_<slug>/article.md`. It
skips the download when `data/articles.jsonl` already exists (`--force` to
rebuild, `--limit N` for a smoke test).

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
| CLI starter | `src/openviking_agent/temporal/starter.py` | `create`, `status`, `run`, `event`, `cancel`; idempotent job creation |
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

### Architecture: Workflow orchestration vs Activities

`AgentJobWorkflow` is the sole orchestrator. It makes only deterministic
decisions from recorded state, calls Activities, waits with
`workflow.wait_condition`, and reads time through `workflow.now()`. It performs
no LLM, OpenViking/tool, filesystem, database or network I/O and reads no
environment variables or random values.

Every side-effecting or non-deterministic operation is an Activity:

| Activity | Responsibility | Side effect |
| --- | --- | --- |
| `decide_next_action` | One model turn (LangGraph/LangChain) and structured decision | LLM HTTP call (repeatable; no durable side effect) |
| `execute_tool` | One scoped tool call through `retrieval.run_tool` | Read-only tools (+ idempotent BM25 cache write) |
| `save_draft` | Atomic draft file write | `REPORTS_DIR/<tenant>/<job>/drafts/<draft_id>.md` |
| `save_final_report` | Atomic final report write | `REPORTS_DIR/<tenant>/<job>/final.md` |
| `publish_report` | Idempotent publication | SQLite row + JSON artifact under `PUBLICATIONS_DB`/`PUBLICATIONS_DIR` |

Temporal provides durable Workflow history/replay, durable timers, Activity
dispatch and retry scheduling. Application code defines the steps, persisted
payloads, timeout/retry/error policies, idempotent publication and storage
paths. An Activity Execution is at-least-once; see the guarantee boundary
below.

### State and artifact locations

| Data | Where it lives | Rebuilt/read after Worker restart |
| --- | --- | --- |
| `JobInput`, `JobState`, `agent_state` (`MessageRecord` list), `completed_steps` (`StepRecord` list), Activity inputs/results, approval update events, terminal `JobResult` | Temporal Workflow event history | Rebuilt deterministically by replay; completed Activity results are reused, not recomputed |
| Drafts and final report | `REPORTS_DIR` (default `<repo>/reports`): `<tenant>/<job>/drafts/<draft_id>.md`, `<tenant>/<job>/final.md` | Read from the shared persistent path; `file://` URI is in history |
| Publication dedup record | `PUBLICATIONS_DB` (default `<REPORTS_DIR>/publications.db`), table `publications` keyed by `idempotency_key` | Read by a retried or post-restart `publish_report` |
| Publication artifact | `PUBLICATIONS_DIR` (default `<REPORTS_DIR>/publications/<publication_id>.json`) | Recreated if missing on the duplicate path |
| Corpus | `data/multihoprag` (read-only for the agent) | Not job state; never used as scratch space |

### Step sequence and persisted results

One loop iteration is one logical step with a 0-based `step_number` passed to
every Activity of the step. Before the next logical step is launched, the
serializable result of the finished step is in `JobState` (Workflow history):

| Step | Activity | Input | Output | Persisted in Workflow state before the next step | Timeout (start-to-close / schedule-to-close) | Retry policy | Safe to repeat? |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Decide | `decide_next_action` | `DecideInput` (`job_id`, `tenant_id`, `question`, `document_ids`, `messages`, `step_number`, `max_steps`, `require_approval`, `approval_granted`, `pending_draft`) | `DecisionResult` (`Decision`, optional AI `MessageRecord`, provider `usage` or `None`) | AI `MessageRecord` appended to `agent_state`; `StepRecord` appended after the step's tool/approval/complete work | 120s / 5 min, both capped by remaining deadline | 3 attempts; 1s, ×2.0, max 15s; non-retryable `InvalidInput`, `PermissionDenied`, `ConfigurationError` | Yes — LLM compute only; repeated calls cost tokens and may return a different decision |
| Tool | `execute_tool` | `ToolInput` (`job_id`, `tenant_id`, `document_ids`, `step_number`, `tool_name`, `arguments`) | `ToolResult` (`tool_name`, `content`, `is_error`) | Tool `MessageRecord` (full result text) appended to `agent_state`; `StepRecord(action=CALL_TOOL, step_number, tool_name, arguments, result_preview[:500], result_chars, is_error)` appended to `completed_steps` | 30s / 2 min, both capped | 3 attempts; same backoff/classification | Safe for current read-only tools; not assumed safe for future tools |
| Approval draft | `save_draft` | `DraftInput` (`job_id`, `tenant_id`, `draft_id`, `content`, `step_number`) | `DraftRef` (`draft_id`, `uri`) | `draft_id`, `draft_uri`, `draft_text`, `approval_id` set; `StepRecord(action=REQUEST_APPROVAL, result_preview=draft_text[:500], result_chars, result_ref=draft_uri)` appended before `wait_condition` | 30s / 2 min, both capped | 3 attempts; same backoff/classification | Yes — atomic overwrite of the same draft path with identical content |
| Approval wait | none (Workflow `wait_condition` + `submit_event` update) | `ApprovalEvent` (`event_id`, `job_id`, `event_type`, `approval_id`, `decision`, `reason`) | `EventAck` (`accepted`, `reason`, `status`) | `approval_result`, `processed_event_ids`; `status=WAITING_EVENT` | Remaining job deadline (durable timer) | n/a | Yes — duplicate `event_id` rejected; wrong state/approval id rejected |
| Final report | `save_final_report` | `ReportInput` (`job_id`, `tenant_id`, `report`, `step_number`) | `ReportRef` (`job_id`, `uri`) | `report`, `report_uri`; `StepRecord(action=COMPLETE, result_preview=report[:500], result_chars, result_ref=report_uri)` appended before `_finish(SUCCEEDED)` | 30s / 2 min, both capped | 3 attempts; same backoff/classification | Yes — atomic overwrite of `final.md` with identical content |
| Publication | `publish_report` | `PublishInput` (`job_id`, `tenant_id`, `report_uri`, `idempotency_key="{job_id}:publish:final"`, `step_number`) | `PublishResult` (`publication_id`, `idempotency_key`, `uri`, `duplicate`) | `publication` set; `StepRecord` appended; `JobResult` returned | 30s / 2 min, both capped | 5 attempts; same backoff/classification | Yes — SQLite primary key `idempotency_key`; repeat returns the existing row with `duplicate=True` and the same deterministic `publication_id` |

`JobResult` carries `job_id`, `status`, `steps_completed`, `report`,
`report_uri`, `publication`, `error`, `draft_id`, `draft_uri`,
`rejection_reason`. `steps_completed` equals the final `step_number` (it
includes the final `COMPLETE` or approval turn). `decide_next_action` forces
finalization when `step_number >= max_steps - 1`.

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

# Submit an approval event to a job waiting in WAITING_EVENT
uv run --locked python -m openviking_agent.temporal.starter event <job_id> \
  --event-type APPROVAL_RESPONSE \
  --approval-id "<job_id>:approval:0" \
  --decision APPROVED \
  --event-id approval-1

# Request cancellation of a queued or running job
uv run --locked python -m openviking_agent.temporal.starter cancel <job_id> \
  --reason "no longer needed"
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
- for a cancelled execution (`WORKFLOW_EXECUTION_STATUS_CANCELED`), prints
  `status: CANCELLED` and `error: cancelled` and exits `0`;
- prints an error and exits non-zero if the execution is unknown.

`event <job_id>` submits an `ApprovalEvent` through the existing
`AgentJobWorkflow.submit_event` Workflow Update and prints the `EventAck`
(`event_id`, `job_id`, `accepted`, `reason`, `status`). `--job-id` is accepted
as an alternative to the positional job id; if both are supplied they must
match. `--event-id` defaults to a generated `uuid4` (not deduplicated across
retries). `--event-type` defaults to `APPROVAL_RESPONSE`. `--approval-id` and
`--decision` are required; `--reason` is optional. Exit codes: `0` accepted,
`1` rejected (`accepted: false` with a machine-readable `reason`), `2` RPC or
update error (for example an unknown or already-closed execution).

`cancel <job_id> [--reason <text>]` calls `describe()` first. If the execution
is running (including queued before the first Workflow task), it calls
`WorkflowHandle.cancel(reason=...)` and prints `cancel_requested: true`; if the
execution is already closed, it prints the terminal status and
`cancel_requested: false` and exits `0`. Unknown jobs and RPC errors print an
error and exit `1`. The cancellation reason is recorded in the
`WorkflowExecutionCancelRequested` history event and the `job_finished`
Workflow log; the CLI does not parse history to display it.

No HTTP API is provided.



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
| `--job-id` | derived | Optional; if supplied it must equal the deterministic ID for `--tenant` + `--idempotency-key` (for `event`, an alternative to the positional job id) |
| `--event-id` | none (generated `uuid4`) | Event deduplication key; generated when omitted, so retries are not deduplicated |
| `--event-type` | `APPROVAL_RESPONSE` | Event type for `event` |
| `--approval-id` | required for `event` | Approval correlation id (`"{job_id}:approval:{step}"`) |
| `--decision` | required for `event` | `APPROVED` or `REJECTED` |
| `--reason` | none for `event`; `""` for `cancel` | Optional rejection reason or cancellation reason |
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

### Timeout, retry and error-classification policy

| Activity | `start_to_close` | `schedule_to_close` | `maximum_attempts` | Backoff | Non-retryable application error types |
| --- | ---: | ---: | ---: | --- | --- |
| `decide_next_action` | 120s | 5 min | 3 | initial 1s, ×2.0, max 15s | `InvalidInput`, `PermissionDenied`, `ConfigurationError` |
| `execute_tool` | 30s | 2 min | 3 | same | same |
| `save_draft` | 30s | 2 min | 3 | same | same |
| `save_final_report` | 30s | 2 min | 3 | same | same |
| `publish_report` | 30s | 2 min | 5 | same | same |

Both timeouts are capped by the positive remaining job deadline
(`bound_activity_timeouts`), so an Activity retry chain cannot continue past
`deadline_at`; an expired deadline yields `TIMED_OUT` / `deadline_expired`.
With `max_steps=16` the hard upper bound is 48 `decide_next_action` attempts,
48 `execute_tool` attempts, 3 `save_draft`, 3 `save_final_report` and 5
`publish_report` attempts (107 physical Activity attempts). The per-call LLM
output ceiling is `LLM_MAX_OUTPUT_TOKENS` (default 2048, sent as
`max_completion_tokens`).

Error classification (Activity side):

| Failure | `ApplicationError.type` | Retried? |
| --- | --- | --- |
| Missing/invalid model configuration, provider 4xx except 408/409/429 (bad key, unknown model, malformed request) | `ConfigurationError` | No |
| Model timeout/connection error, 408/409/429, 5xx, unrecognised provider failure | `LLMError` | Yes (≤3 attempts) |
| Unknown tool, bad tool arguments, unsupported operation, unsupported message role | `InvalidInput` | No |
| Tool `PermissionError` | `PermissionDenied` | No |
| Tool `FileNotFoundError` (missing corpus) | `ConfigurationError` | No |
| Other tool failure (`OpenVikingError`, `OSError`, ...) | `ToolError` | Yes (≤3 attempts) |
| SQLite `OperationalError` locked/busy, `IntegrityError`, other `OSError` | `StorageError` | Yes (≤3 / ≤5 attempts) |
| Other SQLite `OperationalError`/`DatabaseError`, storage `FileNotFoundError`, `TypeError`/`ValueError` | `ConfigurationError` / `InvalidInput` | No |
| Storage `PermissionError` | `PermissionDenied` | No |

Unknown failures default to retryable; only explicitly permanent cases are
non-retryable. After exhaustion the Workflow ends terminal `FAILED` with
`activity_failed:<activity>:<error_type>: <bounded message>`; a permanent
error ends after one attempt with `RETRY_STATE_NON_RETRYABLE_FAILURE`.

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
durable store.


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

Temporal Server persistence must also be durable: Workflow history/replay,
timers and closed-execution retention are the source of truth for orchestration
state and job-creation uniqueness. The local `temporal server start-dev` used
for the Part 1 experiments has default development-server persistence and is
not durable across a Temporal Server restart; the experiments restart Workers
only, not the Temporal Server. A production deployment must use a durable
Temporal Server persistence configuration.


### State model and approval events

Job statuses: `QUEUED`, `RUNNING`, `WAITING_EVENT`, `SUCCEEDED`, `FAILED`,
`CANCELLED`, `TIMED_OUT` (terminal: `SUCCEEDED`, `FAILED`, `CANCELLED`,
`TIMED_OUT`). Terminal statuses are immutable: `_finish` is the only writer of
a terminal status and `submit_event` rejects every event once the job is
terminal. Allowed transitions are:

| From | To | Trigger |
| --- | --- | --- |
| `QUEUED` | `RUNNING`, `CANCELLED`, `TIMED_OUT` | start, cancel request at start, deadline already passed |
| `RUNNING` | `RUNNING`, `WAITING_EVENT`, `SUCCEEDED`, `FAILED`, `CANCELLED`, `TIMED_OUT` | step, approval request, completion, failure, cancel, deadline |
| `WAITING_EVENT` | `RUNNING`, `FAILED`, `CANCELLED`, `TIMED_OUT` | approved approval, rejected approval, cancel, deadline |

Temporal Workflow history is the source of truth for orchestration state and
replay; `get_state` returns `JobStateView`. Reports (`REPORTS_DIR`) and
publication records (`PUBLICATIONS_DB` / `PUBLICATIONS_DIR`) are external
artifacts; the returned `JobResult`/`JobStateView` carry their URIs and
publication result.

The approval event payload (`ApprovalEvent`, delivered through the
`submit_event` Workflow update) has fields:
- `event_id` — unique event identifier used for deduplication;
- `job_id` — must match the target job;
- `event_type` — must be `APPROVAL_RESPONSE`;
- `approval_id` — must match the current approval request
  (`"{job_id}:approval:{step}"`);
- `decision` — `APPROVED` or `REJECTED`;
- `reason` — optional rejection reason.

Processing rules/order (exact, first match wins):
1. `not_initialized` — Workflow state has not been initialized yet.
2. `duplicate_event` — `event_id` was already accepted.
3. `job_id_mismatch` — `event.job_id` does not match the job.
4. `job_terminal` — the job is already terminal (late event).
5. `deadline_expired` — `workflow.now() >= deadline_at`.
6. `not_waiting_for_approval` — status is not `WAITING_EVENT`.
7. `unsupported_event_type` — `event_type` is not `APPROVAL_RESPONSE`.
8. `approval_id_mismatch` — `approval_id` does not match the current request.
9. `invalid_decision` — `decision` is not `APPROVED` or `REJECTED`.
10. accepted — record `event_id`, wake the durable wait, return
    `EventAck(accepted=True, reason="accepted", status=...)`.

Only accepted events are recorded; rejected events are re-validated on
redelivery. A duplicate of an accepted event is always rejected as
`duplicate_event` and never produces a second transition, a second
`save_draft`, or a second publication. A late event after the job is terminal
is rejected as `job_terminal` (or the update is rejected by the server because
the execution is closed) and never changes the terminal state or creates a
publication.

### Deadline semantics

`deadline_at` is **absolute** and computed once on the client:
`deadline_at = created_at + timedelta(seconds=--deadline-seconds)`
(`starter.py`). It is stored in `JobInput` (Workflow history) and in the
Workflow memo, so a duplicate create returns the originally accepted deadline.

- **Queue time counts.** The deadline is not restarted when the Workflow
  starts. The first check is at the start of `run()`, before `RUNNING`, so a
  job that waited in the queue past `deadline_at` ends `TIMED_OUT` /
  `deadline_expired` with `steps_completed=0` and no Activity scheduled.
- **Approval wait counts.** The `wait_condition` timeout is
  `remaining = deadline_at - workflow.now()`, a durable Temporal timer. Time
  spent in `WAITING_EVENT` is not added back.
- **Every Activity launch counts.** `_call_activity` caps both
  `start_to_close_timeout` and `schedule_to_close_timeout` by `remaining`
  (`bound_activity_timeouts`), so a retry chain cannot run past the deadline.
- **Event at or after the deadline.** `submit_event` rejects an event with
  `deadline_expired` when `workflow.now() >= deadline_at`; the deadline is
  re-checked after `wait_condition` resumes, so `TIMED_OUT` outranks
  `approval_rejected`.

Check sites, in order:

| Where | Result |
| --- | --- |
| start of `run()`, before `RUNNING` | `TIMED_OUT` / `deadline_expired` |
| top of every loop iteration | `TIMED_OUT` / `deadline_expired` |
| before every Activity | `DeadlineExpired` → `TIMED_OUT` |
| before the approval wait | `DeadlineExpired` → `TIMED_OUT` |
| during the approval wait | `TimeoutError` → `DeadlineExpired` → `TIMED_OUT` |
| after an `ActivityError` | `TIMED_OUT` if the deadline has passed, else `FAILED` |

Resulting terminal status/error: `status=TIMED_OUT`, `error="deadline_expired"`;
`JobResult.steps_completed` is the number of steps completed before the
deadline. A draft saved before the wait stays in `draft_id`/`draft_uri`.
Limitation: `created_at`/`deadline_at` come from the client clock while the
Workflow compares them with `workflow.now()` (Temporal server time); client/
server clock skew shifts the effective deadline, and the accepted values are
in history and the memo so the skew is observable.

### Cancellation boundaries

Cancellation is requested through Temporal's native mechanism:
`WorkflowHandle.cancel(reason=...)` (the CLI `cancel` command). Temporal records
`WorkflowExecutionCancelRequested` in the Workflow history and delivers the
cancel to the Workflow; inside the Workflow the SDK raises
`asyncio.CancelledError` at the pending `await` and
`workflow.cancellation_reason()` returns the reason (or `""` when the
cancellation had no reason). No external cancellation service or manual state
edit is used.

- **Queued**: `run()` checks `workflow.cancellation_reason()` before
  `RUNNING`. A cancelled queued job becomes `QUEUED → CANCELLED` with no
  Activity scheduled.
- **Running**: the step loop is cancelled at the pending `await`. No new
  Activity is scheduled after the cancellation is observed; the Workflow
  records `CANCELLED`, `error="cancelled"`, logs `job_finished` with
  `status=CANCELLED` and the bounded `cancel_reason`, and re-raises
  `asyncio.CancelledError` so the execution closes as `CANCELED` (not
  `COMPLETED`).
- **Waiting for an event**: the durable `wait_condition` is interrupted by
  `asyncio.CancelledError`; the workflow ends `CANCELLED` rather than
  `TIMED_OUT`. A late approval after cancellation is rejected and is not
  applied to state.
- **In-flight and late Activity results**: Activities use the SDK default
  `CancellationType.TRY_CANCEL`. The cancellation request is sent to the
  in-flight Activity and the Workflow does not wait for it to confirm. A late
  result is recorded by the server but discarded by the closed Workflow; it
  never produces a second transition. The Workflow does not retry an Activity
  after cancellation.
- **Compensation**: none is required. Completed `save_draft` /
  `save_final_report` files remain in place (the draft is the human's input to
  the approval decision). If `publish_report` committed before the
  cancellation was observed, its SQLite row and JSON artifact remain; the
  idempotency key `{job_id}:publish:final` prevents duplicate publications.
  No new publication is created after cancellation.
- **Terminal immutability**: a cancellation request never changes an already
  terminal state. Repeated cancellation requests are idempotent; the CLI
  reports `cancel_requested: false` for an already-closed execution.

### Race-resolution rule

Temporal history order is the tie-breaker, and the Workflow applies a fixed
priority to the outcomes it observes. The priority, highest first, is:

1. **`CANCELLED`** — an external cancel request was delivered
   (`workflow.cancellation_reason() is not None`).
2. **`TIMED_OUT`** — `workflow.now() >= deadline_at`.
3. **`FAILED`** — approval rejected, step limit, unknown action, Activity
   failure.
4. **`SUCCEEDED`** — the final step completed and published.

The rule is encoded in `resolve_race_outcome()` and applied at the start of
`run()`, at the top of every loop iteration, after `wait_condition` resumes
after an approval wait, and after `publish_report` returns. Consequences
include: cancellation wins over timeout; timeout wins over approval rejection
(an event at or after `deadline_at` is rejected with `deadline_expired`, and
the deadline is re-checked after `wait_condition`); cancellation wins over an
approval accepted in the same activation batch; and a step completion that
already returned a terminal `JobResult` is not changed by a later cancel.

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
| `tests/temporal/test_waiting_state_recovery.py` | Separate waiting-state recovery tests (Worker replaced while the job waits for an approval event; the normal approval response is delivered after the restart). Part 2 scenario 6: an in-process Worker replacement and a real `worker_process.py` hard-kill/restart that preserves the wait state, deadline and correlation. |
| `tests/temporal/test_lost_acknowledgment.py` | Scenario 3 (publication committed, Activity acknowledgment lost). |
| `tests/temporal/test_repeated_failures.py` | Scenario 4 (bounded transient retries/backoff, exhaustion, permanent error). |
| `tests/temporal/test_replay.py` | Replay of recorded history with `Replayer`: completed Activity results are reused. |
| `tests/temporal/test_part2_lifecycle.py` | Part 2 event-driven lifecycle, deadline, cancellation (queued/running/waiting/after terminal), race-resolution, invalid-transition, publication and log-correlation tests. |
| `tests/temporal/test_part2_cli.py` | Part 2 CLI tests for `event` (accepted/rejected/duplicate/late) and `cancel` (queued/running/waiting/after terminal) exit codes against the ephemeral Temporal server. |
| `tests/temporal/test_fault_injection.py` | Harness unit tests and the guard that fault injection is test-scoped. |
| `tests/temporal/worker_restart_experiment.py` | Standalone Part 1 experiment against the already-running Temporal Server: all six simulated scenarios (baseline, between-steps, during-Activity, lost acknowledgment, retry exhaustion, permanent-error control) with run IDs, UTC/monotonic timing and raw JSON/CSV output. |
| `tests/temporal/real_llm_job.py` | Separate real-LLM job runner: production Worker + CLI `create`/`status`, configured model and existing OpenViking corpus, independent publication verification and raw measurement output. |
| `tests/temporal/part2_experiment.py` | Standalone Part 2 experiment against the already-running Temporal Server: all six Part 2 scenarios plus invalid-transition and cancellation-timing runs, with run IDs, UTC/monotonic timing, event-receipt → state-transition latency p50/p95, duplicate/late/invalid/terminal-change counts, cancellation stop time and raw JSON/CSV output. |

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

Simulated results are kept separate from real-model measurements: the
automated tests and the simulated experiment use deterministic fake LLM/tool
Activities. No real LLM/API call is made and no token usage or cost is measured
in those runs; simulated counts are labelled `simulated_*` in the experiment
output. The separate real-LLM job (`tests/temporal/real_llm_job.py`) uses the
configured model and the existing OpenViking corpus and is labelled
`simulated: false`; its token usage is reported only when the provider returns
usage metadata.

### Part 2 automated tests

`tests/temporal/test_part2_lifecycle.py`, `tests/temporal/test_part2_cli.py` and
`tests/temporal/test_waiting_state_recovery.py` cover the Part 2 lifecycle with
the same deterministic fake Activities and the ephemeral `WorkflowEnvironment`
(no paid model, API key or OpenViking corpus). `fault_harness` records the
event, attempt, step and cancellation counters/timestamps the tests assert on:
`EventLedger`/`submit_event` (accepted, duplicate and late events with
timestamps), `CancellationProbe` (time from the cancel request until processing
stops and the execution closes), `activity_counts`/`step_counts`,
`publication_rows` (the isolated SQLite sink) and `history_event_names`.

| Part 2 scenario | Test | Asserted evidence |
| --- | --- | --- |
| 1. Approval arrives on time | `test_part2_lifecycle.py::test_approval_on_time_continues_and_completes` | `WAITING_EVENT → RUNNING → SUCCEEDED`, 2 steps, report = draft, one `publish_report` (attempt 1, `duplicate=False`), one publication row/artifact, 1 accepted event |
| 2. Approval does not arrive | `test_part2_lifecycle.py::test_approval_wait_times_out_at_deadline` | `TIMED_OUT` / `deadline_expired` at the deadline, 0 steps, draft preserved, no `publish_report`, no publication, `deadline_expired` log |
| 3. Same event delivered twice | `test_part2_lifecycle.py::test_duplicate_event_is_rejected_without_second_transition_or_publication` | second delivery rejected `duplicate_event`, one `WAITING_EVENT → RUNNING` transition, one `save_draft`, one `publish_report`, one publication row, ledger 1 accepted / 1 duplicate |
| 4. Approval after cancellation or timeout | `test_part2_lifecycle.py::test_approval_after_cancellation_is_rejected_and_terminal_state_unchanged`, `test_approval_after_timeout_is_rejected_and_terminal_state_unchanged` | late event rejected and counted as late, terminal status/result unchanged, no publication, no `RUNNING → SUCCEEDED` transition |
| 5. Approval, cancellation and step completion almost simultaneous | `test_part2_lifecycle.py::test_approval_cancel_and_step_completion_race_resolves_to_cancelled` | `resolve_race_outcome(cancelled=True, deadline_expired=True, approval_rejected=True, step_completed=True) == CANCELLED`; exact terminal `CANCELED`; no publication; terminal unchanged by a second cancel or a late event |
| 6. Worker restarts while waiting | `test_waiting_state_recovery.py::test_worker_process_restart_while_waiting_preserves_wait_state_and_deadline` (real `worker_process.py` hard-kill) and `test_worker_terminated_while_waiting_for_approval_preserves_wait_state` (in-process) | `WAITING_EVENT`, `approval_id`, `draft_uri` and `deadline_at` preserved; job resumes after the normal approval event; step 0 not repeated; one publication row |

Additional assertions in the same files:

- invalid transitions and terminal immutability:
  `test_invalid_event_transitions_are_rejected_with_machine_readable_reasons`
  (end-to-end `not_waiting_for_approval`, `job_id_mismatch`,
  `unsupported_event_type`, `approval_id_mismatch`, `invalid_decision`, then
  accepted, then late) and `test_event_rejection_reasons_direct`
  (`not_initialized`, `job_terminal` for all four terminal statuses,
  `deadline_expired`; `_transition`/`_finish` raise `RuntimeError` with
  `invalid state transition …` / `cannot transition from terminal status …`);
- cancellation while queued, running and waiting with the time until processing
  stops: `test_cancel_while_queued`, `test_cancel_while_running`,
  `test_cancel_while_waiting`, `test_cancel_during_step_completion`,
  `test_cancel_after_approval_keeps_accepted_event`,
  `test_cancel_after_terminal_does_not_change_state` (`CancellationProbe`
  `stop_seconds`/`close_seconds`, no Activity record after the request, history
  `ACTIVITY_TASK_CANCEL_REQUESTED` and `WORKFLOW_EXECUTION_CANCELED`);
- deadline includes queue time: `test_queue_time_counts_toward_deadline`
  (Workflow started with no Worker, waited past the deadline, then a Worker
  started: `TIMED_OUT` with 0 steps and no Activity);
- duplicate and late event counters: `EventLedger.reasons()`, `duplicates`,
  `late`;
- one publication per idempotency key: `_assert_single_publication` /
  `_assert_no_publication` read the isolated SQLite sink and artifact directory;
- correlated logs: `test_logs_correlate_job_step_attempt_and_event` (Workflow
  logs carry `job_id`, `tenant_id`, `step_number`, `workflow_id` and event
  fields; Activity logs carry `activity`, `attempt`, `activity_id`; no draft,
  report or question text is logged).


Commands:

```bash
# Part 2 automated suite (ephemeral WorkflowEnvironment, no model/API key)
uv run --locked pytest tests/temporal/test_part2_lifecycle.py -q
uv run --locked pytest tests/temporal/test_part2_cli.py -q
uv run --locked pytest tests/temporal/test_waiting_state_recovery.py -q
# all Temporal failure/recovery + Part 2 tests
uv run --locked pytest tests/temporal -q
# full suite (the non-temporal integration tests use TEMPORAL_ADDRESS/localhost:7233)
uv run --locked pytest -q
```

Test isolation: every test sets `REPORTS_DIR`, `PUBLICATIONS_DB` and
`PUBLICATIONS_DIR` under pytest `tmp_path` (`storage_env`); the subprocess
Workers receive `--storage-root` and set their own process environment from it.
Nothing uses the repository's `reports/` or `data/` as scratch space.

### Part 3 concurrency, admission and scheduling model (Stages 2–3)

- **Scheduler Workflow** (`src/openviking_agent/temporal/scheduler.py`,
  `SchedulerWorkflow`): the single source of truth for the total concurrent
  step limit (`TOTAL_LIMIT=8`), per-user limit (`PER_USER_LIMIT=2`), pending
  queue bound (`QUEUE_LIMIT=32`), admission and grant ordering. Its state lives
  in Temporal Workflow history (no external scheduler service or state store)
  and is carried across Continue-As-New.
- **Permits at step boundaries**: a job requests a deterministic permit
  `permit_id="{job_id}:{step_number}"` before `decide_next_action` and holds it
  for the whole logical step (`decide_next_action` + `execute_tool`, the draft
  step, or the final save + publication). It releases the permit after the
  step's `StepRecord` and on every exit path (completion, terminal status,
  cancellation, deadline expiry, Activity failure). A running step is not
  forcibly interrupted, so a long step holds its slot for its whole duration
  and short jobs can wait behind long steps at step boundaries.
- **Approval-wait slot release**: `_handle_approval` releases the permit with
  `reason="approval_wait"` after the draft `StepRecord` and before
  `WAITING_EVENT`/`wait_condition`; the job re-requests a new permit for the
  next step after the approval event resumes. A `WAITING_EVENT` job holds no
  permit and does not count toward `active_total`/`active_by_user`.
- **Admission outcome**: the queue limit counts pending permit requests only.
  Overflow is rejected with `PermitAck(state="REJECTED", reason="queue_full")`;
  the job ends `FAILED` with `error="admission_rejected:queue_full"` and
  `admission_state=REJECTED` (initial rejection has `steps_completed=0`). A
  deferred job stays `status=RUNNING` with `admission_state=QUEUED` (observable
  via `get_state`/`status`), an optional `queue_position`, and keeps its
  absolute deadline (queue time counts) and cancellability.
- **Permit protocol idempotency**: per-job high-water marks and stored acks
  deduplicate repeated requests/releases (no double-grant/double-release);
  `job_high_water`/completed markers are retained. `PublishInput` and its
  idempotency key are unchanged.
- **No naive lease auto-release**: `lease_expires_at` is recorded for
  observability only (`stale_permits` in `get_scheduler_state`); permits are
  released explicitly on every exit path or by an operator
  `force_release_permit` with `attested_stopped=True` and structured evidence.
- **Scheduler Continue-As-New**: full `SchedulerState` snapshot (config, active
  permits, ordered queue, `next_enqueue_sequence`, `job_high_water`/`job_state`,
  counters, policy state, job↔permit maps) is passed to the new run; the
  trigger uses `is_continue_as_new_suggested()` or configurable history
  length/size thresholds at the `workflow.all_handlers_finished()` safe point;
  the Workflow ID stays the same so queries/handles keep working.
- **Policy selection**: `SchedulerConfig.policy` (`"fair"` default, `"fifo"`
  comparison) is immutable for a scheduler run, carried in the Continue-As-New
  snapshot and verified by `ensure_scheduler` (`SchedulerConfigMismatchError`
  when an existing scheduler has a different policy/limits). The CLI
  `--policy` and `--scheduler-id` pass the same setting to the scheduler before
  `create_job`; the job Workflow contract is unchanged (the policy is
  scheduler-side only).
- **Fair policy (default): equal-priority round-robin across tenants, FIFO
  within a tenant.** Exact rule (`SchedulerWorkflow._select_next_request` /
  `_select_fair` in `src/openviking_agent/temporal/scheduler.py`): the
  scheduler keeps `PolicyState.rr_ring` (tenants with queued requests, in
  first-enqueue order) and `PolicyState.rr_pointer` (index of the next tenant
  to consider). A tenant is eligible when it has a queued request and
  `active_by_user[tenant] < PER_USER_LIMIT`. The scheduler scans `rr_ring` from
  `rr_pointer`, grants the head request (lowest `enqueue_sequence`) of the
  first eligible tenant, and advances `rr_pointer` to the next tenant
  (`_grant_request` -> `_update_policy_ring`). No weights, no `round_grants`.
  `queued_by_user` is derived from the single global `queued` list, so the
  per-tenant view cannot drift. The ring and pointer are part of the
  Continue-As-New snapshot, so the round-robin position survives Continue-As-New
  and replay; selection uses only replay-derived state, and all scheduler time
  (`enqueued_at`, `granted_at`, queue age) comes from `workflow.now()`.
- **Fairness property (no starvation across users)**: a heavy tenant cannot
  indefinitely displace other tenants' queued work. While a tenant has queued
  work and is below `PER_USER_LIMIT`, it receives at most one grant per round
  before the scan moves to the next tenant in the ring; within a tenant,
  requests are served FIFO by `enqueue_sequence`, so no request is starved by
  later requests of the same tenant. A tenant at its per-user limit is skipped
  (not blocking others) and is considered again as soon as it has capacity.
  Tested by `test_heavy_tenant_does_not_starve_light_tenants` (ten heavy
  requests enqueued first: each light tenant is granted before the heavy
  tenant's third grant, while FIFO serves all ten heavy requests first).
- **Priority is carried but not interpreted**: `JobInput.priority` (default 0)
  is recorded in the permit request, the scheduler logs and `ActivePermit`, but
  the fair policy treats all jobs as equal priority. Because priority is not
  used for ordering, no aging/starvation protection for priorities is
  implemented; the fairness property comes from round-robin across tenants plus
  FIFO within a tenant. Tested by `test_priority_is_carried_but_not_interpreted`.
- **FIFO comparison mode**: `SchedulerConfig.policy="fifo"` runs the same
  scheduler, limits, task queue, Worker(s) and incoming job stream with one
  shared global queue ordered by `enqueue_sequence` (`_select_fifo`): the
  oldest eligible request is granted. `PER_USER_LIMIT` is **kept** in FIFO mode
  (controlled comparison with the same resources; no FIFO-without-per-user-limit
  variant is implemented). A request from a tenant at its limit stays in its
  original queue position and is skipped until the tenant has capacity. The
  only difference between the two runs is `SchedulerConfig.policy`.
- **Scheduler metrics/query**: `get_scheduler_state` returns `config` (including
  `policy`), `active_total`/`active_by_user` (also `active_steps`), `queue_length`
  and the ordered `queued` requests, `oldest_queued_age_seconds`, `stale_permits`,
  `policy_state` (`rr_ring`/`rr_pointer`), `job_high_water`/`job_to_permit` and
  `counters` (requests, grants, queued, rejected, released, duplicate
  requests/releases, grants/completions/rejections by user, `rejected_at_step_0`,
  `rejected_later`, `wait_seconds_by_user`, `max_wait_seconds`,
  `max_wait_seconds_by_user`, `permit_held_seconds_by_user`,
  `max_permit_held_seconds`, `max_queue_length`, `max_active_total`,
  `max_active_by_user`, `max_observed_queue_age_seconds`, `completed_jobs_total`,
  `finished_by_status`, force-release counters). Structured scheduler logs
  (`component="scheduler"`) carry `policy`, `job_id`, `tenant_id`, `step_number`,
  `permit_id`, `priority`, `queue_length`, `active_total`, `active_by_user`,
  `reason`, `admission_state`, `queue_position` and `wait_seconds`.
  **Active steps = granted/active permits** (`active_total`/`active_steps`),
  which is what the scheduler enforces; it is not a count of physically
  executing Activities. The experiment measures executing Activities separately
  from the harness (normally `executing_activities <= active_steps`, but a
  cancelled step's Activity may still run briefly after its permit is released).
- **Temporal native Fairness is not implemented (non-selected alternative)**:
  no `Priority(fairness_key=...)` is set on `start_workflow`. Temporal Task
  Queue Fairness would require `matching.enableFairness=true` on the server
  (the dev server does not set it by default; tests would need
  `WorkflowEnvironment.start_local(dev_server_extra_args=[...])` and the
  experiment's server the same flag), only orders backlogged tasks, is
  per-partition and non-deterministic, and does not provide per-user limits,
  admission or metrics. It is a dispatch-ordering layer only and does not
  replace the scheduler Workflow.
- **Worker settings are a safety net**: `max_concurrent_activities` (default
  100, `MAX_CONCURRENT_ACTIVITIES` override) and `max_concurrent_workflow_tasks`
  (default `max(100, TOTAL_LIMIT * 4)`) are per-Worker;
  `max_concurrent_activities` counts executing Activities (not logical steps,
  and including storage/publish) and is not the global or per-user limit. The
  load experiment's single Activity Worker sets `max_concurrent_activities=12`
  (`TOTAL_LIMIT + 4`).
- **Submission atomicity**: `create_job` remains the durable submission point
  (deterministic Workflow ID, `USE_EXISTING`/`REJECT_DUPLICATE`, memo
  fingerprint). A caller-supplied idempotency key is required for retry
  deduplication; without one the CLI generates a random key.
- **CLI**: `create`/`run` accept `--policy` and `--scheduler-id`, start or reuse
  the scheduler (`ensure_scheduler`, config verification) before `create_job`,
  and `status` prints `admission_state`, `permit_id` and `queue_position` where
  present.
- **Job classes (experiment-only)**: `short` (~1s step) and `long` (~10s step)
  are experiment-only; `JobInput`/production models do not carry `job_class`;
  the experiment manifest maps `job_id -> job_class` and the scheduler does not
  need it.
- **Metrics/measurements**: `docs/part3-report.md` and
  `docs/measurements/part3-runs.json`/`.csv`, `part3-waiting.csv`,
  `part3-share.csv`, `part3-phases.csv`, `part3-jobs.csv` and
  `raw/<run_id>/` (see "Part 3 experiments and measurements" below).
- **Tests**: `tests/temporal/test_part3_concurrency.py` covers total/per-user
  limits, queue rejection/deferral, approval-wait release/re-acquire, permit
  idempotency, release on cancel/deadline, lease safety, Continue-As-New and
  submission atomicity. `tests/temporal/test_part3_fair_scheduling.py` covers
  the fair round-robin order, the FIFO comparison with the same limits and job
  stream, skipping a tenant at its per-user limit, the heavy-tenant fairness
  property, priority being carried but not interpreted, the round-robin pointer
  surviving Continue-As-New, policy selection/mismatch (scheduler and CLI),
  queue limit/dedup/release under both policies, and an end-to-end
  `AgentJobWorkflow` stream under both policies. `tests/temporal/test_part3_stage4.py`
  adds the Stage 4 repeatable suite using the `Part3Harness` in
  `tests/temporal/fault_harness.py` (scheduler query sampling, scheduler
  slot-event recording and executing-Activity overlap): total/per-user limits
  with executing Activities measured separately, admission deferral/rejection,
  step-boundary scheduling and the short-job waiting limitation, scheduler
  metrics/query and the permit-vs-Activity distinction, scheduler replay and
  duplicate request/release after a Worker restart, terminated-Workflow permit
  lease safety, submission atomicity after a simulated crash before/after
  `start_workflow`, `admission_state` transitions via query and CLI `status`,
  release on Activity failure, the single-scheduler invariant, late-request
  high-water retention, fair-vs-FIFO harness order/waiting times, approval-wait
  slot release/re-acquire, low-priority equal treatment and the Worker safety
  net. Existing Part 1/2 tests run with a scheduler on their task queue.

### Part 3 automated tests and load experiment

The Part 3 automated suite uses the ephemeral `WorkflowEnvironment` (started
and shut down by the tests), deterministic fake Activities and the
`Part3Harness`; no paid model, API key or OpenViking corpus is required. Every
test isolates `REPORTS_DIR`, `PUBLICATIONS_DB` and `PUBLICATIONS_DIR` under
pytest `tmp_path` (`storage_env`); nothing uses the repository's `reports/` or
`data/` as scratch space. Fault injection is test-scoped (`FaultPlan` passed
explicitly to a test Worker) and disabled by default; no environment variable
enables it.

```bash
# Part 3 automated suite (ephemeral WorkflowEnvironment, no model/API key)
uv run --locked pytest tests/temporal/test_part3_concurrency.py -q
uv run --locked pytest tests/temporal/test_part3_fair_scheduling.py -q
uv run --locked pytest tests/temporal/test_part3_stage4.py -q
# all Temporal failure/recovery + Part 2 + Part 3 tests
uv run --locked pytest tests/temporal -q
# full suite (the non-temporal integration tests use TEMPORAL_ADDRESS/localhost:7233)
uv run --locked pytest -q
```

The Part 3 load experiment uses the same scheduler, deterministic simulated
Activities and isolated temporary storage against the running Temporal Server.
It uses four tenants (`tenant-heavy` + `tenant-a`/`tenant-b`/`tenant-c`), two
experiment-only job classes (`short` ~1s steps, `long` ~10s steps), three
phases (steady, burst, recovery), three recorded seeds and both policies
(`fair`, `fifo`); each run uses one Activity Worker process
(`worker_process.py --role activity`) with `max_concurrent_activities >=
total_limit` and an in-process Workflow Worker for the scheduler and job
Workflows. It writes `docs/measurements/part3-runs.json`/`.csv`,
`part3-waiting.csv`, `part3-share.csv`, `part3-phases.csv`, `part3-jobs.csv`
and `raw/<run_id>/` files:

```bash
uv run --locked python tests/temporal/part3_experiment.py \
  --output-dir docs/measurements
# optional: --address localhost:7233 --work-dir C:\temp\part3-experiment \
#           --run-id part3-local --repetitions 3
# one seed/policy at a time (merges into part3-runs.json):
uv run --locked python tests/temporal/part3_experiment.py \
  --output-dir docs/measurements --seeds 20261223 --policies fair
```

Temporal native Fairness is **not** used in Part 3 (the scheduler's
`fair`/`fifo` policies are the scheduling mechanism), so the server does not
need `--dynamic-config-value matching.enableFairness=true` and the tests do not
start `WorkflowEnvironment` with `dev_server_extra_args`. If Fairness were
used, the server would need `--dynamic-config-value
matching.enableFairness=true` and the test environment would need
`WorkflowEnvironment.start_local(dev_server_extra_args=["--dynamic-config-value", "matching.enableFairness=true"])`,
plus a negative control with Fairness disabled.

### Part 3 experiments and measurements

The measured Part 3 results, run identifiers, environment details, raw file
locations, result tables, trade-offs, limitations and report answers are in
[`docs/part3-report.md`](docs/part3-report.md). Raw machine-readable
measurements are in `docs/measurements/`:

- `part3-runs.json` / `part3-runs.csv` — all 6 runs (3 seeds × 2 policies) with
  the scheduler limits, policy, seed, per-run metrics, per-job records, waiting
  observations, phase summaries, scheduler final state/history and assertions;
- `part3-waiting.csv` — per-run × tenant × class × scope waiting-time stats
  (`n`, p50, p95, min, max, mean);
- `part3-share.csv` — per-run × tenant share of submitted/grants/completions/
  succeeded/permit-held/Activity-execution work;
- `part3-phases.csv` — per-run × phase summary (queue length, active steps,
  executing Activities, submitted/completed/succeeded/rejected, grants, max
  wait, oldest queued age);
- `part3-jobs.csv` — per-job timestamps, completion duration, status/error,
  attempts, publications, waiting times, permit-held/Activity-execution seconds;
- `raw/<run_id>/run.json`, `manifest.json`, `events.jsonl`,
  `workflow-logs.jsonl`, `scheduler-samples.jsonl`, `history.json`,
  `harness-config.json`, `scheduler-final.json` — per-run raw files.

Experiment configuration: `TOTAL_LIMIT=8`, `PER_USER_LIMIT=2`, `QUEUE_LIMIT=32`,
`tick_seconds=1.0`; four tenants (`tenant-heavy` 40% + `tenant-a`/`tenant-b`/
`tenant-c` 20% each); two experiment-only job classes (`short` 1.0s step delay,
`long` 10.0s step delay; 2 logical steps per job; `job_class` is not in
`JobInput`/production models); three phases (steady 0–24s, 12 jobs; burst
24–39s, 60 jobs; recovery 39–59s, 8 jobs; 80 jobs/run); seeds 20261223,
20261224, 20261225; deadline 120s; one Activity Worker process with
`max_concurrent_activities=12` (`total_limit + 4`) and
`max_concurrent_workflow_tasks=100`; deterministic fake
`decide_next_action`/`execute_tool` and real `save_final_report`/
`publish_report` against isolated temp storage; `get_scheduler_state` sampled
every 0.5s.

Measurement points: waiting time = enqueue -> permit grant
(`wait_seconds = granted_at - enqueued_at` from the scheduler's
`workflow.now()`); step-start latency (secondary) = scheduler
`permit_requested` log timestamp -> first `decide_next_action` Activity
`started` timestamp (wall clock); **active steps = granted/active permits**
(`active_total`/`active_steps`), not physically executing Activities;
`executing_activities` is measured separately from the Activity event log
(overlapping `started` to `completed`/`failed`/`cancelled` intervals);
completion duration = submission -> `job_finished` Workflow log timestamp;
throughput = succeeded/terminal jobs / (last completion - first submission).
Percentiles are nearest-rank with the absolute observation count `n` reported
alongside p95.

Measured results (experiment run `part3-20261222T165814Z-919854`, 6 runs, 0
assertion failures): fair 164 succeeded / 76 rejected / 0 deadline-expired;
FIFO 162 succeeded / 78 rejected / 0 deadline-expired (240 jobs per policy).
Pooled succeeded throughput 0.393 jobs/s (fair) vs 0.376 jobs/s (FIFO); max
active steps 8 and max executing Activities 8 in every run; max queue length
32 (the queue limit); max wait 58.8s (fair) / 58.4s (FIFO); max oldest queued
age 57.9s (fair) / 57.9s (FIFO); 0 duplicate logical publications and 0
duplicate publication commits. The heavy tenant's permit p95 waiting time is
54–56s in both policies; the light tenants' permit p95 is 15.8–24.4s (fair) vs
17.2–24.5s (FIFO). The fair policy reduces some light-tenant tail waiting times
and the overall completion p95 (96.9s vs 102.5s) at the cost of a slightly
higher completion p50 (25.4s vs 24.1s); the per-user limit is the dominant
isolation mechanism. Token usage is `not applicable (simulated)`; monetary cost
is `not reported (pricing unknown)`. Temporal native Fairness is not used (no
`matching.enableFairness=true` flag; no negative control applicable).


#### Part 3 report answers

- **Where is job state stored?** Job orchestration state (`JobInput`,
  `JobState`, `agent_state`, `completed_steps`, Activity inputs/results,
  approval events, terminal `JobResult`) is in Temporal Workflow history and is
  rebuilt by replay. Scheduler state (active permits, ordered queue,
  `next_enqueue_sequence`, per-job high-water marks, counters, policy state,
  job↔permit maps) is in the scheduler Workflow history and is rebuilt by
  replay/Continue-As-New. External artifacts: drafts/final reports in
  `REPORTS_DIR`, publication rows in `PUBLICATIONS_DB` (SQLite, primary key
  `idempotency_key`), publication artifacts in `PUBLICATIONS_DIR`, corpus in
  `data/`.
- **What happens if a failure occurs between a state update and publication of
  the next event?** The Workflow's state is not a separate database write; it
  is the deterministic result of replaying the Workflow history. A state update
  (e.g. appending a `StepRecord`, setting `status`/`admission_state`) is an
  in-memory mutation re-derived on replay. The next event (scheduling an
  Activity, sending a signal, creating a timer) is a Workflow command recorded
  atomically with the Workflow task completion. If a Worker fails before the
  Workflow task completes, the task is retried and the Workflow replays from
  history, re-issuing the same commands; if it fails after the task completes,
  the commands are durable (the Activity task is in the task queue, the signal
  is delivered, the timer is set). For the scheduler, signal handlers mutate
  state and append acks to the in-memory outbox; if a Worker fails before the
  ack signal is recorded, replay re-runs the handler, rebuilds the outbox and
  re-sends the ack; the job's `permit_ack` handler is idempotent. For external
  side effects, the Activity is at-least-once and the publication idempotency
  key prevents duplicate logical publications.
- **Which operations may be repeated, and how do you limit the consequences of
  retries?** LLM/tool Activities (`decide_next_action`, `execute_tool`) may be
  repeated; they are compute/read-only (the BM25 cache write is idempotent).
  Repeated LLM calls may cost tokens and return a different decision; the
  Workflow uses the first completed result recorded in history.
  `save_draft`/`save_final_report` are idempotent atomic overwrites of the same
  path with identical content. `publish_report` is idempotent via the SQLite
  primary key `idempotency_key`; a retry returns the existing row with
  `duplicate=True` and the same `publication_id`. Permit requests/releases are
  idempotent via per-job high-water marks and stored acks; duplicate requests
  return the same ack; duplicate releases are ignored (no double-decrement).
  `create_job` is idempotent via the deterministic Workflow ID and
  `USE_EXISTING`/`REJECT_DUPLICATE` + memo fingerprint; a retry with the same
  tenant/key returns the same job; a conflicting payload is rejected.
  `submit_event` is idempotent via `event_id` dedup. Retry consequences are
  limited by bounded attempts, exponential backoff, non-retryable error types,
  deadline-capped timeouts and the idempotency mechanisms above.
- **How do you resolve races between cancellation, deadline expiry and
  completion?** `resolve_race_outcome` encodes the precedence `CANCELLED` >
  `TIMED_OUT` > `FAILED` > `SUCCEEDED`; Temporal history order is the
  tie-breaker. It is applied at the start of `run()`, at the top of every loop
  iteration, after `wait_condition` resumes after an approval wait, and after
  `publish_report` returns. An admission rejection is a `FAILED` outcome, but a
  cancel or deadline observed at the same time outranks it. Terminal states are
  immutable.


- **What ensures fairness, and what happens during sustained overload?**
  Fairness: the scheduler's equal-priority round-robin across tenants with
  queued work, skipping tenants at `PER_USER_LIMIT`, FIFO within a tenant; no
  weights/aging; priority is carried but not interpreted. A heavy tenant gets
  at most one grant per round while it has queued work and is below its
  per-user limit; light tenants are not starved. FIFO comparison keeps the
  per-user limit and serves the oldest eligible request. Sustained overload:
  the queue limit (32 pending permit requests) bounds accepted work; overflow
  is rejected with `admission_rejected:queue_full` (`FAILED`,
  `admission_state=REJECTED`); deferred jobs stay `RUNNING` with
  `admission_state=QUEUED` and keep their deadline (queue time counts) and
  cancellability; the scheduler never exceeds `TOTAL_LIMIT`/`PER_USER_LIMIT`;
  jobs whose deadline expires while queued end `TIMED_OUT`/`deadline_expired`
  and release their queued request. The system does not silently drop or block
  forever.
- **Which guarantees come from Temporal and which are implemented in
  application code?** Temporal: durable Workflow history/replay, durable
  timers, `wait_condition`, updates/signals/queries, Workflow cancellation,
  cross-Workflow signals via external handles, Activity dispatch and retry
  scheduling, Worker concurrency options, Workflow ID policies
  (`USE_EXISTING`/`REJECT_DUPLICATE`), Continue-As-New, at-least-once Activity
  execution. Application code: the concurrency model (total/per-user limits,
  queue limit, admission), the scheduler Workflow's state machine and
  fair/FIFO policies, the permit protocol and idempotency (high-water marks),
  release on every exit path, approval-wait slot release, step-boundary
  scheduling, the state model and transitions, deadline checks, cancellation
  boundaries, the race-resolution rule, event deduplication, idempotent
  publication (SQLite key), deterministic job creation (Workflow ID + memo
  fingerprint), structured logs, metrics/query and the experiment.
- **What happens if the CLI crashes after submission, and how does the
  scheduler recover or continue as new?** `create_job` is the durable
  submission point: the CLI calls `start_workflow` with a deterministic
  Workflow ID and `USE_EXISTING`/`REJECT_DUPLICATE`; once the Workflow is
  started, the job is durable in Temporal history and runs independently of the
  CLI. If the CLI crashes after `start_workflow` returns (or before it prints
  the job ID), the job continues; a retry of `create` with the same tenant/key
  returns the same job (memo fingerprint and original timestamps) and creates
  no duplicate. If the CLI crashes before `start_workflow` is accepted, no job
  exists; a retry creates it. The scheduler is a separate long-running
  Workflow; it recovers by replay from its history and continues as new with
  the full `SchedulerState` snapshot (config, active permits, ordered queue,
  `next_enqueue_sequence`, `job_high_water`/`job_state`, counters, policy
  state, job↔permit maps) when the history thresholds are reached, at the
  `workflow.all_handlers_finished()` safe point. The Workflow ID stays the
  same, so external handles and `get_scheduler_state` queries keep working.
  The job Workflow re-sends permit requests/releases on replay; the scheduler
  dedups them via per-job high-water marks.


### Part 2 experiments and measurements

The measured Part 2 results, run identifiers, environment details, raw file
locations, result tables and limitations are in
[`docs/part2-report.md`](docs/part2-report.md). Raw machine-readable
measurements are in `docs/measurements/`:

- `part2-runs.json` / `part2-runs.csv` — all 11 scenarios × 5 repetitions
  (the six required Part 2 scenarios, `invalid_transition_events`, and the
  cancellation-timing runs `cancel_while_queued`/`cancel_while_running`/
  `cancel_while_waiting`);
- `raw/<run_id>/events.jsonl`, `raw/<run_id>/history.json` and
  `raw/<run_id>/workflow-logs.jsonl` — per-run Activity attempt recorder,
  Temporal history summary and Workflow structured log records with UTC
  timestamps.

Run the measured Part 2 experiment against the already-running Temporal Server
(no new server, no model/API key; deterministic simulated Activities):

```bash
uv run --locked python tests/temporal/part2_experiment.py \
  --output-dir docs/measurements
# optional: --address localhost:7233 --work-dir C:\temp\part2-experiment \
#           --run-id part2-local --repetitions 5
```

| Part 2 scenario | Automated test | Experiment scenario | Command |
| --- | --- | --- | --- |
| 1. Approval arrives on time | `test_part2_lifecycle.py::test_approval_on_time_continues_and_completes` | `approval_on_time` | `uv run --locked python tests/temporal/part2_experiment.py --output-dir docs/measurements` |
| 2. Approval does not arrive | `test_part2_lifecycle.py::test_approval_wait_times_out_at_deadline` | `approval_missing_timeout` | same experiment command |
| 3. Same event delivered twice | `test_part2_lifecycle.py::test_duplicate_event_is_rejected_without_second_transition_or_publication` | `duplicate_event` | same experiment command |
| 4. Approval after cancellation or timeout | `test_part2_lifecycle.py::test_approval_after_cancellation_is_rejected_and_terminal_state_unchanged`, `test_approval_after_timeout_is_rejected_and_terminal_state_unchanged` | `late_approval_after_cancel`, `late_approval_after_timeout` | same experiment command |
| 5. Approval, cancellation and step completion almost simultaneous | `test_part2_lifecycle.py::test_approval_cancel_and_step_completion_race_resolves_to_cancelled` | `race_approval_cancel_completion` | same experiment command |
| 6. Worker restarts while waiting | `test_waiting_state_recovery.py::test_worker_process_restart_while_waiting_preserves_wait_state_and_deadline` | `worker_restart_while_waiting` | same experiment command |
| Invalid transitions / terminal immutability | `test_part2_lifecycle.py::test_invalid_event_transitions_are_rejected_with_machine_readable_reasons`, `test_event_rejection_reasons_direct` | `invalid_transition_events` | same experiment command |
| Cancellation while queued/running/waiting | `test_part2_lifecycle.py::test_cancel_while_queued`, `test_cancel_while_running`, `test_cancel_while_waiting` | `cancel_while_queued`, `cancel_while_running`, `cancel_while_waiting` | same experiment command |

Manual CLI walkthrough (production Worker + CLI `create`/`status`/`event`/`cancel`):

```bash
# Terminal 1: Worker
uv run --locked python -m openviking_agent.temporal.worker

# Terminal 2: create a job that waits for approval, then approve it
uv run --locked python -m openviking_agent.temporal.starter create \
  "Who is the individual?" --tenant tenant-a --idempotency-key part2-1 \
  --require-approval --deadline-seconds 300
uv run --locked python -m openviking_agent.temporal.starter status <job_id>
uv run --locked python -m openviking_agent.temporal.starter event <job_id> \
  --event-type APPROVAL_RESPONSE --approval-id "<job_id>:approval:0" \
  --decision APPROVED --event-id approval-1
# duplicate delivery of the same event_id is rejected (exit 1, duplicate_event)
# cancel a queued/running/waiting job (exit 0, cancel_requested: true)
uv run --locked python -m openviking_agent.temporal.starter cancel <job_id> \
  --reason "no longer needed"
uv run --locked python -m openviking_agent.temporal.starter status <job_id>
```

Part 2 guarantee boundaries: one logical publication per `idempotency_key` in
the tested SQLite sink; terminal states are immutable; duplicate `event_id`
deliveries and late events never produce a second transition or publication;
cancellation stops new steps at the documented boundary and does not require
compensation; the event-receipt → state-transition latency is measured between
Workflow log records (primary) and from client submission (secondary). Token
usage is `not applicable (simulated)` and monetary cost is `not reported
(pricing unknown)`.


### Reproducing the Part 1 scenarios

All commands run from the repo root with `uv run --locked`. The simulated
experiment connects to the already-running Temporal Server (`TEMPORAL_ADDRESS`
or `--address`, default `localhost:7233`), uses unique task queues and isolated
temporary storage, and writes raw JSON/CSV plus per-run event/history files
under `docs/measurements/`.

| Scenario | Automated test | Experiment scenario | Command |
| --- | --- | --- | --- |
| 1. Normal completion, no failure | `tests/test_agent_job_workflow.py::test_happy_path_calls_tool_then_completes` | `baseline_no_failure` | `uv run --locked python tests/temporal/worker_restart_experiment.py --output-dir docs/measurements` |
| 2. Worker terminated between steps, then restart | `tests/temporal/test_worker_termination.py::test_worker_terminated_between_steps_resumes_without_approval_event` | `worker_terminated_between_steps` | same experiment command |
| 3. Worker terminated during a simulated LLM/tool Activity, timeout detection and retry after restart | `tests/temporal/test_worker_termination.py::test_worker_hard_killed_during_tool_activity_times_out_and_retries` | `worker_terminated_during_tool_activity` | same experiment command |
| 4. Publication committed, Activity acknowledgment lost, retry with the same key | `tests/temporal/test_lost_acknowledgment.py::test_publication_committed_ack_lost_retries_without_duplicate` | `publication_ack_lost` | same experiment command |
| 5. Repeated transient failures until retry exhaustion | `tests/temporal/test_repeated_failures.py::test_repeated_transient_failure_exhausts_retries_and_fails_clearly` | `repeated_transient_failure_exhausted` | same experiment command |
| 5b. Permanent-error control | `tests/temporal/test_repeated_failures.py::test_permanent_error_is_not_retried` | `permanent_error_control` | same experiment command |
| Real-LLM job (separate, no failure injected) | n/a | n/a | `uv run --locked python tests/temporal/real_llm_job.py --output-dir docs/measurements` |

Focused automated runs:

```bash
uv run --locked pytest tests/temporal -q
uv run --locked pytest tests/temporal/test_worker_termination.py -q
uv run --locked pytest tests/temporal/test_lost_acknowledgment.py tests/temporal/test_repeated_failures.py -q
```

The experiment script accepts `--address`, `--work-dir`, `--output-dir`
(default `docs/measurements`) and `--run-id` (default
`part1-<UTC timestamp>-<short uuid>`). The real-LLM script starts the
production Worker, uses the CLI `create`/`status` operations, stores artifacts
under `reports/part1-real-llm/` by default, and independently verifies the
SQLite row, publication artifact, report file and Workflow result.

### Part 1 experiments and measurements

The measured results, run identifiers, environment details, raw file locations
and limitations are in [`docs/part1-report.md`](docs/part1-report.md). Raw
machine-readable measurements are in `docs/measurements/`:

- `part1-runs.json` / `part1-runs.csv` — all simulated scenarios (baseline,
  between-steps, during-Activity, lost acknowledgment, retry exhaustion,
  permanent-error control);
- `raw/<run_id>/events.jsonl` and `raw/<run_id>/history.json` — per-run
  Activity attempt recorder and Temporal history summary;
- `part1-real-llm.json` / `part1-real-llm.csv` and
  `raw/<real-run-id>/` — the separate real-model run (Worker log, CLI outputs,
  history, report, publication artifact, verification).

### Recovery, retry and idempotency guarantees

| Mechanism | What it guarantees | What it does not guarantee |
| --- | --- | --- |
| Worker restart recovery | Temporal replays the Workflow from event history; `JobState`, the transcript and completed `StepRecord`s are rebuilt; completed Activity results in history are reused, not recomputed; the job resumes automatically when a Worker polls the same task queue | It does not make an in-flight Activity's external call happen once; a lost attempt has no completion event and is retried |
| Activity retry | Temporal retries a failed or timed-out Activity Execution under the configured policy (bounded attempts, exponential backoff, non-retryable error types, deadline-capped timeouts) | It does not guarantee a single physical LLM/tool call; a timed-out or Worker-lost attempt may execute again, and a repeated LLM call may return a different decision |
| External side-effect idempotency | `publish_report` uses one stable `idempotency_key` per logical publication (`{job_id}:publish:final`); the SQLite `publications` table enforces `idempotency_key` as its primary key; a retry after a committed-but-unacknowledged publication returns the existing `publication_id` with `duplicate=True` and creates no second row | It is not exactly-once Activity execution and not exactly-once behavior in arbitrary external systems; only the tested SQLite sink is covered |

Exact guarantee boundary: **one logical publication per `idempotency_key` in
the tested SQLite sink**. LLM/tool Activities may execute more than once if
their completion is uncertain; repeated computation is not a duplicate
publication. Job-creation uniqueness relies on Temporal namespace retention of
the closed execution (see the scope boundary above).

### Scope and pending work

- Part 1: durable multi-step execution, bounded retries, idempotent
  publication, restart recovery, experiments and measurements.
- Part 2: event-driven lifecycle, approval wait/correlation,
  event deduplication and inappropriate-state handling, deadline enforcement,
  cancellation while queued/running/waiting, the race-resolution rule, and the
  CLI `event`/`cancel` operations. The existing approval `submit_event` update
  is preserved.
- Part 2 automated tests: the six required scenarios, invalid
  transitions/terminal immutability, cancellation timing, queue-time deadline,
  duplicate/late event counters, one publication per idempotency key and
  correlated logs (see "Part 2 automated tests" above).
- Part 2 experiments and measurements: `tests/temporal/part2_experiment.py`,
  `docs/part2-report.md` and `docs/measurements/part2-runs.json`/`.csv` with
  per-run raw files (see "Part 2 experiments and measurements" above).
- Part 3 (Stages 2–3): total/per-user concurrency limits, admission/queue
  bound, permit protocol and approval-wait slot release, the fair round-robin
  scheduling policy, the FIFO comparison mode, starvation protection (priority
  is carried but not interpreted, so all jobs are equal and no aging is
  needed), the scheduler metrics query/logs and the policy selection.
- Part 3 (Stage 5): the seeded load experiment
  (`tests/temporal/part3_experiment.py`; four tenants, two experiment-only job
  classes, three phases, three seeds × two policies), `docs/part3-report.md`
  and `docs/measurements/part3-*` with per-run raw files (see "Part 3
  experiments and measurements" above).
- No HTTP API is provided.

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

# Part 1 experiment against the already-running Temporal Server
# (TEMPORAL_ADDRESS or --address; default localhost:7233). It does not start
# another server; it launches real Worker processes (worker_process.py), kills
# them and starts replacement processes on the same task queue, and runs all
# Part 1 scenarios (baseline, between-steps, during-Activity, lost
# acknowledgment, retry exhaustion, permanent-error control). It writes raw
# JSON/CSV and per-run event/history files under docs/measurements/ (~60s).
uv run --locked python tests/temporal/worker_restart_experiment.py \
  --output-dir docs/measurements
# optional explicit address / isolated work directory / run id:
uv run --locked python tests/temporal/worker_restart_experiment.py \
  --address localhost:7233 --work-dir C:\temp\restart-experiment \
  --output-dir docs/measurements --run-id part1-local

# Separate real-LLM job (production Worker + CLI create/status; configured
# model and existing OpenViking corpus; no failure injected):
uv run --locked python tests/temporal/real_llm_job.py \
  --output-dir docs/measurements
```

Test/experiment isolation: every in-process test sets `REPORTS_DIR`,
`PUBLICATIONS_DB` and `PUBLICATIONS_DIR` under pytest `tmp_path`; subprocess
Workers receive `--storage-root` and set their own process environment from it;
the experiment uses a fresh temporary directory (`tempfile.mkdtemp`). Nothing
uses the repository's `reports/` or `data/` as scratch space.

Measured results from the Stage 5 run (simulated Activities, real wall-clock)
are in [`docs/part1-report.md`](docs/part1-report.md) and
`docs/measurements/part1-runs.json`. Key numbers from that run: baseline
completion 0.188s; between-steps completion 6.047s with 0.046s from replacement
Worker ready to the first resumed step and 0 repeated step-0 attempts;
during-Activity completion 31.235s with 31.006s from the lost attempt start to
the retry start (30s Start-To-Close timeout + 1s backoff) and 1 repeated tool
attempt; lost-acknowledgment completion 1.203s with 2 publish attempts, 1 row,
1 artifact and 0 duplicate logical publications; retry exhaustion 3.110s with
3 tool attempts, observed gaps 1.010s/2.013s and terminal `FAILED`; permanent
error control 0.094s with 1 attempt and no retry. The separate real-LLM run
completed in 20.531s with 3 steps, 3 LLM calls, provider-reported usage
(7928 input / 105 output / 8033 total tokens), 1 publication row and 0
duplicates.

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
- Part 3 scheduling is implemented in the scheduler Workflow (round-robin fair
  policy and FIFO comparison); the load experiment and report are in
  `tests/temporal/part3_experiment.py` and `docs/part3-report.md`. The
  scheduler enforces `TOTAL_LIMIT`/`PER_USER_LIMIT` on granted/active permits
  (`active_steps` is not a count of physically executing Activities); permits
  are not auto-released on a timer; a hard-terminated Workflow's permit is held
  until an operator `force_release_permit` with attestation/evidence. FIFO
  keeps `PER_USER_LIMIT`; no weights/aging; priority is carried but not
  interpreted. Temporal native Fairness is not used (no
  `matching.enableFairness=true` flag; no negative control applicable). No HTTP
  API is provided.

