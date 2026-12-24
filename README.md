# OpenViking Agent

A document-research agent built with LangGraph and OpenViking, wrapped in a
Temporal harness for durable long-running jobs, external approval, cancellation,
recovery, and fair workload scheduling.

## What is included

- A one-shot agent CLI for querying the MultiHopRAG corpus.
- A Temporal job harness with durable Workflow state, retries, deadlines,
  approval events, cancellation, and idempotent publication.
- A Temporal scheduler Workflow with admission control, global/per-tenant
  concurrency limits, fair scheduling, and FIFO comparison mode.
- Automated tests, reproducible failure/load experiments, and reports with raw
  measurements.

The assignment brief is in [`docs/task-long-running-agents-en.md`](docs/task-long-running-agents-en.md).

## Stack and architecture

**Selected harness: Temporal.** Temporal was chosen because Workflow history
and replay provide durable orchestration state, while Activities provide
retryable execution boundaries and Temporal timers support durable deadlines
and approval waits. LangGraph/LangChain run the agent decision logic inside
Activities; OpenViking provides document retrieval.

| Component | Implementation | Responsibility |
|---|---|---|
| CLI / client | `src/openviking_agent/temporal/starter.py` | Create jobs, query status, submit approval events, and request cancellation |
| Worker | `src/openviking_agent/temporal/worker.py` | Validates storage paths and registers Workflows/Activities on `openviking-agent-jobs` |
| Job creation | `src/openviking_agent/temporal/job_creation.py` | Deterministic job/Workflow IDs, request fingerprint, memo, and Temporal ID policies |
| Scheduler | `src/openviking_agent/temporal/scheduler.py` | Admission, permits, concurrency limits, and fair/FIFO grant ordering |
| Job Workflow | `src/openviking_agent/temporal/workflows.py` | Deterministic step orchestration, state transitions, deadlines, approval wait, and terminal result |
| Activities | `src/openviking_agent/temporal/activities.py` | LLM decisions, tool calls, draft/final report writes, and publication |
| Models | `src/openviking_agent/temporal/models.py` | Serializable job, event, scheduler, and result payloads |
| Persistence | `src/openviking_agent/temporal/storage.py` | Report files and SQLite publication idempotency |
| Retrieval scope | `src/openviking_agent/temporal/retrieval.py` | Tenant/document access scope enforcement |
| Observability | `src/openviking_agent/temporal/observability.py` | Structured logs correlated by job, tenant, step, attempt, and event; secret redaction |

The production task queue is `openviking-agent-jobs`. The Worker registers both
`AgentJobWorkflow` and `SchedulerWorkflow`.

```text
CLI
 ├─ ensure/reuse SchedulerWorkflow
 └─ create/query/update/cancel AgentJobWorkflow
             │
             ├─ request step permit ──> SchedulerWorkflow
             │                            ├─ total limit: 8
             │                            ├─ per-tenant limit: 2
             │                            └─ pending queue limit: 32
             │
             └─ Activities: decide → tool (optional) → approval (optional)
                                      → save report → publish
```

The `fair` policy (default) is equal-priority round-robin across tenants and
FIFO within each tenant. `fifo` is the comparison policy: one shared FIFO queue.
Both policies use the same limits. A job waiting for approval releases its
permit and therefore does not occupy a step slot.

## State and event model

### Job states

Terminal states are `SUCCEEDED`, `FAILED`, `CANCELLED`, and `TIMED_OUT`.
Terminal states are immutable.

| Current state | Allowed next states |
|---|---|
| `QUEUED` | `RUNNING`, `CANCELLED`, `TIMED_OUT` |
| `RUNNING` | `RUNNING`, `WAITING_EVENT`, `SUCCEEDED`, `FAILED`, `CANCELLED`, `TIMED_OUT` |
| `WAITING_EVENT` | `RUNNING`, `FAILED`, `CANCELLED`, `TIMED_OUT` |

Admission is tracked separately from the job lifecycle in `admission_state`:
`NONE`, `QUEUED`, `GRANTED`, or `REJECTED`. A job deferred by the scheduler can
therefore have `status=RUNNING` and `admission_state=QUEUED`. Queue overflow is
observable as `admission_state=REJECTED` and
`error=admission_rejected:queue_full`.

### Approval event contract

An approval response is delivered through the `submit_event` Workflow Update.
The payload is:

```json
{
  "event_id": "approval-1",
  "job_id": "job-...",
  "event_type": "APPROVAL_RESPONSE",
  "approval_id": "job-...:approval:0",
  "decision": "APPROVED",
  "reason": null
}
```

`decision` must be `APPROVED` or `REJECTED`; `reason` is optional. The
`approval_id` must match the current request (`{job_id}:approval:{step}`).

The handler checks events in this order; the first matching rejection reason
wins:

1. `not_initialized`
2. `duplicate_event`
3. `job_id_mismatch`
4. `job_terminal`
5. `deadline_expired`
6. `not_waiting_for_approval`
7. `unsupported_event_type`
8. `approval_id_mismatch`
9. `invalid_decision`
10. Accept the event, record its `event_id`, and wake the durable wait.

Only accepted event IDs are stored. Redelivery of an accepted event is rejected
as `duplicate_event`; late or invalid events do not change job state or create a
publication.

### Deadlines, cancellation, and races

- `deadline_at` is absolute and is set when the job is accepted. Queue time,
  Activity retries, and approval waiting all count toward it.
- Cancellation uses Temporal's native Workflow cancellation. The Workflow
  stops launching new steps when cancellation is observed at an await
  boundary. An in-flight Activity may finish briefly; a late result is not
  applied to the closed Workflow. Already-committed external effects are not
  rolled back.
- Race precedence is `CANCELLED` > `TIMED_OUT` > `FAILED` > `SUCCEEDED`.
  Temporal history order breaks ties between events.

### State and side-effect durability

| Data | Source of truth |
|---|---|
| Job input/state, completed step records, Activity results, approval updates, terminal result | Temporal Workflow history; reconstructed by replay |
| Scheduler queue, active permits, policy state, counters | Scheduler Workflow history; carried across Continue-As-New |
| Drafts and final reports | `REPORTS_DIR` |
| Publication idempotency record | SQLite database at `PUBLICATIONS_DB` |
| Publication JSON artifact | `PUBLICATIONS_DIR` |
| Document corpus | OpenViking service; the expected URI prefix is `viking://resources/multihoprag/` |

Temporal Activity execution is at-least-once. LLM and tool computations may
repeat after a timeout or lost Worker; this project does not claim exactly-once
execution. Publication is deduplicated within the SQLite sink using the stable
key `{job_id}:publish:final` (the table's primary key). This guarantees one
logical publication per key in that sink, not exactly-once effects in arbitrary
external systems.

Job creation uses a deterministic Workflow ID derived from `tenant_id` and the
caller-supplied idempotency key. Retrying the same request returns the existing
job; reusing the key with a different payload is rejected. Closed-job
deduplication depends on Temporal retaining the closed execution.

## Setup

### Requirements

- Python 3.12
- [`uv`](https://docs.astral.sh/uv/)
- Temporal CLI and a reachable Temporal Server
- A reachable OpenViking server with the MultiHopRAG corpus available at
  `viking://resources/multihoprag/`
- An OpenAI-compatible LLM endpoint for real agent runs

**Infrastructure note:** the supplied project contains application code and
configuration for connecting to Temporal and OpenViking. The local
`temporal server start-dev` server is suitable for development/experiments;
its default development persistence is not a production durability setup and
does not survive a Temporal Server restart.

### Install and configure

From the repository root:

```bash
uv sync --locked
cp .env.example .env
```

Set the values in `.env` for your environment:

```dotenv
OPENVIKING_URL=http://localhost:1933
OPENVIKING_API_KEY=

LLM_URL=<OpenAI-compatible base URL>
LLM_API_KEY=<API key>
MODEL=<model name>

LLM_MAX_OUTPUT_TOKENS=2048
LOG_LEVEL=INFO
TEMPORAL_ADDRESS=localhost:7233
```

`REPORTS_DIR`, `PUBLICATIONS_DB`, and
`PUBLICATIONS_DIR` are optional; their defaults are under `reports/`. They must
point to persistent paths shared by every Worker that can execute jobs. The
SQLite implementation is intended for a local/shared-filesystem deployment
with working file locks; use a different `PublicationStore` implementation
before relying on SQLite over an arbitrary network filesystem or across hosts.

Start a local Temporal development server in a separate terminal, if one is
not already running:

```bash
temporal server start-dev --ui-port 8233
```

Temporal gRPC listens on `localhost:7233`; the UI is at
`http://localhost:8233`. Set `TEMPORAL_ADDRESS` when using a different address.

Start the OpenViking service separately and make sure its corpus is populated.
`Scripts/download_multihoprag.py` downloads the dataset and creates a local
`data/` mirror; it does **not** provision OpenViking or upload the corpus:

```bash
uv run --locked python Scripts/download_multihoprag.py
```

### Run the Worker and submit a job

Terminal 1:

```bash
uv run --locked python -m openviking_agent.temporal.worker
```

Terminal 2:

```bash
# Create a job; save the printed job_id.
uv run --locked python -m openviking_agent.temporal.starter create \
  "Who is the individual associated with the cryptocurrency industry facing a criminal trial?" \
  --tenant tenant-a \
  --idempotency-key request-123

# Inspect the job.
uv run --locked python -m openviking_agent.temporal.starter status <job_id>

# Optional: create and wait for the terminal result.
uv run --locked python -m openviking_agent.temporal.starter run \
  "Who is the individual?" --tenant tenant-a --idempotency-key request-124
```

Useful job options include `--tenant` (default `tenant-demo`),
`--idempotency-key` (no default; a random key is generated when omitted, so
retries are not deduplicated), `--deadline-seconds` (default `600`),
`--max-steps` (default `16`), `--priority` (default `0`),
`--require-approval`, repeatable `--document-id`, `--policy fair|fifo`
(default `fair`), and `--scheduler-id`.

The one-shot agent CLI is also available:

```bash
uv run --locked openviking-agent "Ask a question about the corpus"
```

### Submit an approval and cancel a job

Create a job with `--require-approval`, then use the `job_id` and current
`approval_id` returned by `status`:

```bash
uv run --locked python -m openviking_agent.temporal.starter event <job_id> \
  --event-type APPROVAL_RESPONSE \
  --approval-id "<approval_id_from_status>" \
  --decision APPROVED \
  --event-id approval-1

# Repeat the same event command with the same event-id:
# the second delivery is rejected as duplicate_event.

uv run --locked python -m openviking_agent.temporal.starter cancel <job_id> \
  --reason "no longer needed"
```

The `event` command exits `0` when accepted, `1` when rejected, and `2` for an
RPC/Update error. Supply the same `--event-id` when retrying delivery; omitting
it generates a new ID and therefore does not deduplicate retries.

## Tests and reproducible experiments

Key automated checks are grouped as follows.

`tests/temporal/` (ephemeral `WorkflowEnvironment`, fake LLM/tool Activities,
isolated temporary storage; no paid model, API key, or OpenViking corpus):

- Worker recovery, replay, and lost publication acknowledgements:
  `test_worker_termination.py`, `test_waiting_state_recovery.py`,
  `test_replay.py`, and `test_lost_acknowledgment.py`.
- Bounded retries, retry exhaustion, and permanent-error control:
  `test_repeated_failures.py`; fault-injection guard: `test_fault_injection.py`.
- Event validation, terminal-state immutability, deadlines, and cancellation:
  `test_part2_lifecycle.py` and `test_part2_cli.py`.
- Global/per-tenant limits, queue admission, permit release, and fair-vs-FIFO
  scheduling: `test_part3_concurrency.py`, `test_part3_fair_scheduling.py`,
  and `test_part3_stage4.py`.

`tests/` (need a running Temporal Server at `TEMPORAL_ADDRESS`, default
`localhost:7233`):

- Job creation and idempotency: `test_job_creation.py`.
- Workflow behavior, retry policies, race resolution, and idempotent
  publication: `test_agent_job_workflow.py` and `test_workflow_policies.py`.

```bash
# All Temporal recovery, lifecycle, scheduler, and concurrency tests.
uv run --locked pytest tests/temporal -q

# Full test suite (tests/ needs a running Temporal Server at TEMPORAL_ADDRESS).
uv run --locked pytest -q

# Lint application and test code.
uv run --locked ruff check src tests
```

Reproduce the measured scenarios against an already-running Temporal Server:

```bash
# Part 1: baseline, Worker termination, lost publication acknowledgement,
# retry exhaustion, and permanent-error control.
uv run --locked python tests/temporal/worker_restart_experiment.py \
  --output-dir docs/measurements

# Part 2: approvals, missing/late/duplicate events, cancellation, and
# Worker restart while waiting.
uv run --locked python tests/temporal/part2_experiment.py \
  --output-dir docs/measurements

# Part 3: seeded fair-vs-FIFO load experiment (3 seeds × 2 policies).
uv run --locked python tests/temporal/part3_experiment.py \
  --output-dir docs/measurements
```

The experiment scripts use deterministic simulated LLM/tool Activities. They
write summary JSON/CSV files and per-run raw event/history/log files under
`docs/measurements/`. They do not start a Temporal Server; `TEMPORAL_ADDRESS`
must point to one that is already running.

For one real-model run, configure the LLM and OpenViking settings and run:

```bash
uv run --locked python tests/temporal/real_llm_job.py \
  --output-dir docs/measurements
```

The real-model run is separate from the simulated failure/load experiments.
Token usage is reported only when the model provider returns usage metadata.

## Reports and raw data

| Deliverable | Location |
|---|---|
| Part 1 design notes | [`docs/part1-design.md`](docs/part1-design.md) |
| Part 1 recovery report | [`docs/part1-report.md`](docs/part1-report.md) |
| Part 2 design notes | [`docs/part2-design.md`](docs/part2-design.md) |
| Part 2 lifecycle report | [`docs/part2-report.md`](docs/part2-report.md) |
| Part 3 design notes | [`docs/part3-design.md`](docs/part3-design.md) |
| Part 3 load/fairness report | [`docs/part3-report.md`](docs/part3-report.md) |
| Machine-readable measurements and per-run raw files | [`docs/measurements/`](docs/measurements/) |
| Dataset notes | [`docs/DATASET.md`](docs/DATASET.md) |
| OpenViking reference | [`docs/OPENVIKING.md`](docs/OPENVIKING.md) |

The reports contain environment details, experiment configuration, run IDs,
raw-file inventories, measurements, result tables, limitations, and
reproduction commands. `docs/part3-report.md` also contains the trade-offs
discussion and the answers to the assignment's report questions.

## Scope and guarantees

- Temporal provides Workflow history/replay, durable timers, Activity
  dispatch/retry scheduling, cancellation delivery, Workflow ID policies, and
  Continue-As-New.
- Application code implements the state machine, deadlines, event
  deduplication, scheduler/admission policy, permit protocol, retry/error
  classification, structured logging, and publication idempotency.
- Activity policies (`workflows.py`): `decide_next_action` 120s start-to-close /
  5 min schedule-to-close / 3 attempts; `execute_tool`, `save_draft`,
  `save_final_report` 30s / 2 min / 3 attempts; `publish_report` 30s / 2 min /
  5 attempts; exponential backoff 1s ×2.0, max 15s; both timeouts capped by the
  remaining job deadline. Non-retryable error types: `InvalidInput`,
  `PermissionDenied`, `ConfigurationError`; other failures are retried up to
  the attempt limit.
- The scheduler enforces limits on active permits/logical steps, not a
  direct count of physical Activity executions. Steps are scheduled at
  boundaries; a running step is not pre-empted.
- The fair policy prevents a tenant with a large queue from indefinitely
  displacing other eligible tenants. Priority is carried in the job model but
  is not used for ordering; the current fair policy treats jobs equally.
- Temporal Server persistence and the report/publication storage paths must be
  durable in a production deployment. Worker restart recovery does not protect
  against loss of the Temporal Server's own development database.
