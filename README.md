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

